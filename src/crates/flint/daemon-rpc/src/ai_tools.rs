//! AI Tools & Developer Workflow JSON-RPC command pack for `flint-daemon-rpc`.
//!
//! Covers five host-agnostic local developer domains without any Tauri or
//! `openbitfun-core` dependencies:
//! - **Model Pool** (`model_pool_api.rs` / `ModelPoolAPI.ts`)
//! - **Diff & Patch** (`diff_api.rs` / `DiffAPI.ts`)
//! - **File & Session Snapshots** (`snapshot_service.rs` / `SnapshotAPI.ts` / `SnapshotStorageAPI.ts`)
//! - **Managed Git Worktrees** (`worktree_api.rs` / `WorktreeAPI.ts`) — strictly non-overlapping
//!   with `git.rs` (`git_list_worktrees`, `git_add_worktree`, `git_remove_worktree` live in `git.rs`)
//! - **Token Usage Statistics** (`token_usage_api.rs` / `tokenUsageStatisticsApi.ts`)

use crate::config::{atomic_write_json, resolve_flint_data_dir, unwrap_request, ConfigStore};
use crate::{DaemonEventBus, DaemonRouter};
use chrono::{DateTime, Datelike, Duration, NaiveDate, Timelike, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::process::Command;
use tokio::sync::Mutex;
use uuid::Uuid;

const MODEL_POOL_DOCUMENT_VERSION: u32 = 1;
const WORKTREE_REGISTRY_VERSION: u32 = 1;
const TOKEN_USAGE_STORE_VERSION: u32 = 1;
// Rotate bounded daily pages; this is an I/O limit, never a limit on history.
const TOKEN_USAGE_PAGE_SIZE: usize = 512;
const DEFAULT_DIFF_CONTEXT_LINES: usize = 3;
const MAX_LCS_CELLS: usize = 4_000_000;
mod token_ledger;
mod token_stats;
pub use token_ledger::StoredTokenUsageRecord;
pub use token_stats::{UsageChannel, UsageRoute, UsageStatisticsEntry};

static ATOMIC_BLOB_SEQ: AtomicU64 = AtomicU64::new(0);

// ---------------------------------------------------------------------------
// Parameter extraction & atomic file helpers
// ---------------------------------------------------------------------------

fn get_str<'a>(obj: &'a Value, keys: &[&str]) -> Option<&'a str> {
    keys.iter()
        .find_map(|key| obj.get(*key).and_then(Value::as_str))
}

fn get_non_empty_str<'a>(obj: &'a Value, keys: &[&str]) -> Option<&'a str> {
    get_str(obj, keys)
        .map(str::trim)
        .filter(|value| !value.is_empty())
}

fn get_bool(obj: &Value, keys: &[&str]) -> Option<bool> {
    keys.iter()
        .find_map(|key| obj.get(*key).and_then(Value::as_bool))
}

fn get_u64(obj: &Value, keys: &[&str]) -> Option<u64> {
    keys.iter()
        .find_map(|key| obj.get(*key).and_then(Value::as_u64))
}

fn get_usize(obj: &Value, keys: &[&str]) -> Option<usize> {
    get_u64(obj, keys).and_then(|v| usize::try_from(v).ok())
}

fn serialize_json<T: Serialize>(value: T, label: &str) -> Result<Value, String> {
    serde_json::to_value(value).map_err(|err| format!("Failed to serialize {label}: {err}"))
}

fn atomic_write_bytes(path: &Path, bytes: &[u8]) -> Result<(), String> {
    let parent = path
        .parent()
        .filter(|dir| !dir.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent)
        .map_err(|err| format!("Failed to create directory '{}': {err}", parent.display()))?;

    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("blob.tmp");
    let seq = ATOMIC_BLOB_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_path = parent.join(format!(".{file_name}.tmp.{}.{seq}", std::process::id()));

    let write_res = (|| -> std::io::Result<()> {
        let mut file = fs::File::create(&tmp_path)?;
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

    if let Err(err) = fs::rename(&tmp_path, path) {
        let _ = fs::remove_file(&tmp_path);
        return Err(format!(
            "Failed to atomically replace '{}': {err}",
            path.display()
        ));
    }

    Ok(())
}

fn read_json_or_default<T: for<'de> Deserialize<'de> + Default>(path: &Path) -> T {
    match fs::read_to_string(path) {
        Ok(content) => serde_json::from_str::<T>(&content).unwrap_or_default(),
        Err(_) => T::default(),
    }
}

fn now_unix_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn now_system_timestamp() -> (u64, u32) {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(d) => (d.as_secs(), d.subsec_nanos()),
        Err(_) => (0, 0),
    }
}

fn sanitize_path_key(raw: &str) -> String {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in raw.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    let slug: String = raw
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
        .take(24)
        .collect();
    if slug.is_empty() {
        format!("ws-{hash:016x}")
    } else {
        format!("{slug}-{hash:016x}")
    }
}

fn normalize_path_string(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    let path = Path::new(trimmed);
    let resolved = fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let mut s = resolved.to_string_lossy().replace('\\', "/");
    if let Some(stripped) = s.strip_prefix("//?/") {
        s = stripped.to_string();
    }
    while s.len() > 1 && s.ends_with('/') && !s.ends_with(":/") {
        s.pop();
    }
    s
}

fn paths_equal(a: &str, b: &str) -> bool {
    let na = normalize_path_string(a);
    let nb = normalize_path_string(b);
    if cfg!(windows) {
        na.eq_ignore_ascii_case(&nb)
    } else {
        na == nb
    }
}

// ---------------------------------------------------------------------------
// Domain 1: Model Pool DTOs & helpers
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ModelSelection {
    Model { model_ref: String },
    Pool { pool_id: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelPoolHealthStatus {
    Unverified,
    Available,
    CoolingDown,
    Probing,
    NeedsAttention,
    Disabled,
    Missing,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelPoolContextBudget {
    pub context_window: u32,
    pub input_limit: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelPoolMemberStatus {
    pub model_id: String,
    pub status: ModelPoolHealthStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_at_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_budget: Option<ModelPoolContextBudget>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelPoolBinding {
    pub pool_id: String,
    pub model_id: String,
    pub configuration_fingerprint: String,
    pub generation: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionModelTarget {
    pub session_id: String,
    pub selection: ModelSelection,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_model_id: Option<String>,
    #[serde(default)]
    pub reasoning_preset: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub binding: Option<ModelPoolBinding>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct ModelPoolDefinition {
    #[serde(default)]
    pub id: String,
    pub name: String,
    pub strategy: String,
    #[serde(default)]
    pub member_model_ids: Vec<String>,
    #[serde(flatten)]
    pub extensions: BTreeMap<String, Value>,
}

impl ModelPoolDefinition {
    fn validate(&self) -> Result<(), String> {
        if self.id.trim().is_empty() || self.name.trim().is_empty() {
            return Err("Model pool ID and name are required".to_string());
        }
        if !matches!(self.strategy.as_str(), "ordered" | "balanced") {
            return Err(format!(
                "Unsupported model pool strategy: '{}'",
                self.strategy
            ));
        }
        let mut seen = HashSet::new();
        for member in &self.member_model_ids {
            if member.trim().is_empty()
                || matches!(member.as_str(), "primary" | "fast" | "auto" | "default")
            {
                return Err("Pool members must reference concrete model configurations".to_string());
            }
            if !seen.insert(member.as_str()) {
                return Err("A model configuration cannot appear twice in a pool".to_string());
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct ModelPoolDocument {
    pub version: u32,
    #[serde(default)]
    pub pools: Vec<Value>,
    #[serde(flatten)]
    pub extensions: BTreeMap<String, Value>,
}

impl Default for ModelPoolDocument {
    fn default() -> Self {
        Self {
            version: MODEL_POOL_DOCUMENT_VERSION,
            pools: Vec::new(),
            extensions: BTreeMap::new(),
        }
    }
}

impl ModelPoolDocument {
    fn get_pool(&self, id: &str) -> Result<ModelPoolDefinition, String> {
        if self.version != MODEL_POOL_DOCUMENT_VERSION {
            return Err(format!(
                "Unsupported model pool schema version: {}",
                self.version
            ));
        }
        let mut matches = self
            .pools
            .iter()
            .filter(|value| value.get("id").and_then(Value::as_str) == Some(id));
        let entry = matches
            .next()
            .ok_or_else(|| format!("Model pool not found: {id}"))?;
        if matches.next().is_some() {
            return Err(format!("Duplicate model pool ID: {id}"));
        }
        let pool: ModelPoolDefinition = serde_json::from_value(entry.clone())
            .map_err(|err| format!("Model pool needs repair: {id}: {err}"))?;
        pool.validate()?;
        Ok(pool)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct MemberRuntimeHealth {
    status: ModelPoolHealthStatus,
    reason: Option<String>,
    retry_at_ms: Option<u64>,
}

fn generate_pool_id() -> String {
    const ALPHABET: &[u8; 36] = b"abcdefghijklmnopqrstuvwxyz0123456789";
    loop {
        let random = Uuid::new_v4();
        let bytes = &random.as_bytes()[..6];
        if bytes.iter().any(|b| *b >= 252) {
            continue;
        }
        let suffix: String = bytes
            .iter()
            .map(|b| ALPHABET[usize::from(*b) % ALPHABET.len()] as char)
            .collect();
        return format!("model-pool-{suffix}");
    }
}

fn pool_fingerprint(pool: &ModelPoolDefinition) -> String {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for part in std::iter::once(pool.id.as_str())
        .chain(std::iter::once(pool.strategy.as_str()))
        .chain(pool.member_model_ids.iter().map(String::as_str))
    {
        for byte in part.as_bytes() {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
        hash ^= 0xff;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("{hash:016x}")
}

// ---------------------------------------------------------------------------
// Domain 2: Pure Rust Diff & Unified Patch engine
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DiffOptions {
    #[serde(default, alias = "ignoreWhitespace")]
    pub ignore_whitespace: Option<bool>,
    #[serde(default, alias = "contextLines")]
    pub context_lines: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiffLine {
    pub line_type: String,
    pub content: String,
    pub old_line_number: Option<usize>,
    pub new_line_number: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiffHunk {
    pub old_start: usize,
    pub old_lines: usize,
    pub new_start: usize,
    pub new_lines: usize,
    pub lines: Vec<DiffLine>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiffResult {
    pub hunks: Vec<DiffHunk>,
    pub additions: usize,
    pub deletions: usize,
    pub changes: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LineEdit {
    Equal(usize, usize),
    Delete(usize),
    Insert(usize),
}

fn normalize_ws_line(line: &str) -> String {
    line.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn lcs_edits(old_keys: &[String], new_keys: &[String]) -> Vec<LineEdit> {
    let old_len = old_keys.len();
    let new_len = new_keys.len();

    let mut prefix = 0usize;
    while prefix < old_len && prefix < new_len && old_keys[prefix] == new_keys[prefix] {
        prefix += 1;
    }

    let mut suffix = 0usize;
    while suffix < (old_len - prefix)
        && suffix < (new_len - prefix)
        && old_keys[old_len - 1 - suffix] == new_keys[new_len - 1 - suffix]
    {
        suffix += 1;
    }

    let mut edits = Vec::with_capacity(old_len.max(new_len));
    for i in 0..prefix {
        edits.push(LineEdit::Equal(i, i));
    }

    let mid_old = &old_keys[prefix..old_len - suffix];
    let mid_new = &new_keys[prefix..new_len - suffix];
    let m = mid_old.len();
    let n = mid_new.len();

    if m == 0 {
        for j in 0..n {
            edits.push(LineEdit::Insert(prefix + j));
        }
    } else if n == 0 {
        for i in 0..m {
            edits.push(LineEdit::Delete(prefix + i));
        }
    } else if m.saturating_mul(n) <= MAX_LCS_CELLS {
        let cols = n + 1;
        let mut dp = vec![0u32; (m + 1) * cols];
        for i in (0..m).rev() {
            for j in (0..n).rev() {
                dp[i * cols + j] = if mid_old[i] == mid_new[j] {
                    dp[(i + 1) * cols + (j + 1)] + 1
                } else {
                    dp[(i + 1) * cols + j].max(dp[i * cols + (j + 1)])
                };
            }
        }

        let mut i = 0usize;
        let mut j = 0usize;
        while i < m && j < n {
            if mid_old[i] == mid_new[j] {
                edits.push(LineEdit::Equal(prefix + i, prefix + j));
                i += 1;
                j += 1;
            } else if dp[(i + 1) * cols + j] >= dp[i * cols + (j + 1)] {
                edits.push(LineEdit::Delete(prefix + i));
                i += 1;
            } else {
                edits.push(LineEdit::Insert(prefix + j));
                j += 1;
            }
        }
        while i < m {
            edits.push(LineEdit::Delete(prefix + i));
            i += 1;
        }
        while j < n {
            edits.push(LineEdit::Insert(prefix + j));
            j += 1;
        }
    } else {
        // Fallback for very large changed regions: keep memory bounded.
        for i in 0..m {
            edits.push(LineEdit::Delete(prefix + i));
        }
        for j in 0..n {
            edits.push(LineEdit::Insert(prefix + j));
        }
    }

    let suffix_old_start = old_len - suffix;
    let suffix_new_start = new_len - suffix;
    for k in 0..suffix {
        edits.push(LineEdit::Equal(
            suffix_old_start + k,
            suffix_new_start + k,
        ));
    }

    edits
}

/// Computes a pure-Rust line-by-line hunk diff matching `diff_api.rs` and `DiffAPI.ts`.
pub fn compute_line_diff(
    old_content: &str,
    new_content: &str,
    options: &DiffOptions,
) -> DiffResult {
    let old_lines: Vec<&str> = old_content.lines().collect();
    let new_lines: Vec<&str> = new_content.lines().collect();
    let ignore_ws = options.ignore_whitespace.unwrap_or(false);
    let context_lines = options.context_lines.unwrap_or(DEFAULT_DIFF_CONTEXT_LINES);

    let old_keys: Vec<String> = old_lines
        .iter()
        .map(|l| {
            if ignore_ws {
                normalize_ws_line(l)
            } else {
                (*l).to_string()
            }
        })
        .collect();
    let new_keys: Vec<String> = new_lines
        .iter()
        .map(|l| {
            if ignore_ws {
                normalize_ws_line(l)
            } else {
                (*l).to_string()
            }
        })
        .collect();

    let edits = lcs_edits(&old_keys, &new_keys);

    // Find non-equal edit index ranges, expanded by context_lines and merged when overlapping.
    let mut ranges: Vec<(usize, usize)> = Vec::new();
    for (idx, edit) in edits.iter().enumerate() {
        if !matches!(edit, LineEdit::Equal(_, _)) {
            let start = idx.saturating_sub(context_lines);
            let end = (idx + context_lines + 1).min(edits.len());
            if let Some(last) = ranges.last_mut() {
                if start <= last.1 {
                    last.1 = last.1.max(end);
                    continue;
                }
            }
            ranges.push((start, end));
        }
    }

    let mut hunks = Vec::with_capacity(ranges.len());
    let mut additions = 0usize;
    let mut deletions = 0usize;

    for (start, end) in ranges {
        let mut hunk_lines = Vec::with_capacity(end - start);
        let mut old_start = 0usize;
        let mut new_start = 0usize;
        let mut old_count = 0usize;
        let mut new_count = 0usize;

        for edit in &edits[start..end] {
            match *edit {
                LineEdit::Equal(oi, ni) => {
                    if old_start == 0 {
                        old_start = oi + 1;
                    }
                    if new_start == 0 {
                        new_start = ni + 1;
                    }
                    hunk_lines.push(DiffLine {
                        line_type: "context".to_string(),
                        content: old_lines.get(oi).copied().unwrap_or("").to_string(),
                        old_line_number: Some(oi + 1),
                        new_line_number: Some(ni + 1),
                    });
                    old_count += 1;
                    new_count += 1;
                }
                LineEdit::Delete(oi) => {
                    if old_start == 0 {
                        old_start = oi + 1;
                    }
                    hunk_lines.push(DiffLine {
                        line_type: "delete".to_string(),
                        content: old_lines.get(oi).copied().unwrap_or("").to_string(),
                        old_line_number: Some(oi + 1),
                        new_line_number: None,
                    });
                    old_count += 1;
                    deletions += 1;
                }
                LineEdit::Insert(ni) => {
                    if new_start == 0 {
                        new_start = ni + 1;
                    }
                    hunk_lines.push(DiffLine {
                        line_type: "add".to_string(),
                        content: new_lines.get(ni).copied().unwrap_or("").to_string(),
                        old_line_number: None,
                        new_line_number: Some(ni + 1),
                    });
                    new_count += 1;
                    additions += 1;
                }
            }
        }

        if !hunk_lines.is_empty() {
            hunks.push(DiffHunk {
                old_start,
                old_lines: old_count,
                new_start,
                new_lines: new_count,
                lines: hunk_lines,
            });
        }
    }

    DiffResult {
        hunks,
        additions,
        deletions,
        changes: additions + deletions,
    }
}

/// Formats a [`DiffResult`] into a standard unified diff string.
pub fn format_unified_patch(diff: &DiffResult) -> String {
    let mut out = String::new();
    for hunk in &diff.hunks {
        out.push_str(&format!(
            "@@ -{},{} +{},{} @@\n",
            hunk.old_start, hunk.old_lines, hunk.new_start, hunk.new_lines
        ));
        for line in &hunk.lines {
            let prefix = match line.line_type.as_str() {
                "add" => '+',
                "delete" => '-',
                _ => ' ',
            };
            out.push(prefix);
            out.push_str(&line.content);
            out.push('\n');
        }
    }
    out
}

#[derive(Debug, Clone)]
struct ParsedPatchHunk {
    old_start: usize,
    new_start: usize,
    lines: Vec<(char, String)>,
}

fn parse_hunk_range(token: &str) -> Result<(usize, usize), String> {
    let body = token
        .strip_prefix('-')
        .or_else(|| token.strip_prefix('+'))
        .ok_or_else(|| format!("Invalid unified diff hunk range: '{token}'"))?;
    if let Some((start_str, count_str)) = body.split_once(',') {
        let start = start_str
            .parse::<usize>()
            .map_err(|_| format!("Invalid hunk start line: '{token}'"))?;
        let count = count_str
            .parse::<usize>()
            .map_err(|_| format!("Invalid hunk line count: '{token}'"))?;
        Ok((start, count))
    } else {
        let start = body
            .parse::<usize>()
            .map_err(|_| format!("Invalid hunk start line: '{token}'"))?;
        Ok((start, 1))
    }
}

fn parse_unified_patch(patch: &str) -> Result<Vec<ParsedPatchHunk>, String> {
    let mut hunks = Vec::new();
    let mut current: Option<ParsedPatchHunk> = None;

    for raw_line in patch.lines() {
        let line = raw_line.strip_suffix('\r').unwrap_or(raw_line);
        if let Some(rest) = line.strip_prefix("@@ ") {
            if let Some(prev) = current.take() {
                hunks.push(prev);
            }
            let header = rest
                .split(" @@")
                .next()
                .ok_or_else(|| format!("Malformed unified diff hunk header: '{line}'"))?;
            let mut parts = header.split_whitespace();
            let old_tok = parts
                .next()
                .ok_or_else(|| format!("Missing old range in hunk header: '{line}'"))?;
            let new_tok = parts
                .next()
                .ok_or_else(|| format!("Missing new range in hunk header: '{line}'"))?;
            let (old_start, _) = parse_hunk_range(old_tok)?;
            let (new_start, _) = parse_hunk_range(new_tok)?;
            current = Some(ParsedPatchHunk {
                old_start,
                new_start,
                lines: Vec::new(),
            });
            continue;
        }

        if current.is_some() {
            if line.starts_with("\\ No newline at end of file") {
                continue;
            }
            if line.starts_with("diff ")
                || line.starts_with("--- ")
                || line.starts_with("+++ ")
                || line.starts_with("index ")
            {
                if let Some(prev) = current.take() {
                    hunks.push(prev);
                }
                continue;
            }
            if let Some(hunk) = current.as_mut() {
                match line.chars().next() {
                    Some(first @ (' ' | '+' | '-')) => {
                        hunk.lines.push((first, line[1..].to_string()));
                    }
                    None => {
                        hunk.lines.push((' ', String::new()));
                    }
                    Some(_) => {}
                }
            }
        }
    }

    if let Some(last) = current {
        hunks.push(last);
    }

    Ok(hunks)
}

fn hunk_matches_at(lines: &[String], start_idx: usize, expected: &[String]) -> bool {
    if start_idx + expected.len() > lines.len() {
        return false;
    }
    expected
        .iter()
        .enumerate()
        .all(|(offset, exp)| lines[start_idx + offset] == *exp)
}

fn find_hunk_position(lines: &[String], hint_idx: usize, expected: &[String]) -> Option<usize> {
    if expected.is_empty() {
        return Some(hint_idx.min(lines.len()));
    }
    if hunk_matches_at(lines, hint_idx, expected) {
        return Some(hint_idx);
    }
    for delta in 1..=50usize {
        if let Some(up) = hint_idx.checked_sub(delta) {
            if hunk_matches_at(lines, up, expected) {
                return Some(up);
            }
        }
        let down = hint_idx + delta;
        if hunk_matches_at(lines, down, expected) {
            return Some(down);
        }
    }
    None
}

/// Applies (or reverses) a unified diff patch to `content` in pure Rust.
pub fn apply_unified_patch(content: &str, patch: &str, reverse: bool) -> Result<String, String> {
    if patch.trim().is_empty() {
        return Ok(content.to_string());
    }

    let hunks = parse_unified_patch(patch)?;
    if hunks.is_empty() {
        return Ok(content.to_string());
    }

    let had_trailing_newline = content.ends_with('\n');
    let line_ending = if content.contains("\r\n") {
        "\r\n"
    } else {
        "\n"
    };
    let mut lines: Vec<String> = content.lines().map(str::to_string).collect();
    let mut line_offset: isize = 0;

    for (hunk_idx, hunk) in hunks.iter().enumerate() {
        let mut expected_old = Vec::new();
        let mut replacement = Vec::new();

        for (tag, text) in &hunk.lines {
            let effective_tag = if reverse {
                match *tag {
                    '+' => '-',
                    '-' => '+',
                    other => other,
                }
            } else {
                *tag
            };
            match effective_tag {
                ' ' => {
                    expected_old.push(text.clone());
                    replacement.push(text.clone());
                }
                '-' => {
                    expected_old.push(text.clone());
                }
                '+' => {
                    replacement.push(text.clone());
                }
                _ => {}
            }
        }

        let raw_start = if reverse {
            hunk.new_start
        } else {
            hunk.old_start
        };
        let base_idx = raw_start.saturating_sub(1);
        let hint = (base_idx as isize + line_offset).max(0) as usize;

        let match_pos = find_hunk_position(&lines, hint, &expected_old).ok_or_else(|| {
            format!(
                "Failed to apply patch hunk #{} near line {}",
                hunk_idx + 1,
                hint + 1
            )
        })?;

        let old_len = expected_old.len();
        let new_len = replacement.len();
        lines.splice(match_pos..match_pos + old_len, replacement);
        line_offset += new_len as isize - old_len as isize;
    }

    if lines.is_empty() {
        return Ok(String::new());
    }

    let mut result = lines.join(line_ending);
    if had_trailing_newline {
        result.push_str(line_ending);
    }
    Ok(result)
}

// ---------------------------------------------------------------------------
// Domain 3: Snapshot Store DTOs & persistence
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum StoragePeriod {
    SevenDays,
    ThirtyDays,
    All,
}

impl StoragePeriod {
    fn from_str_or_default(raw: Option<&str>) -> Self {
        match raw.unwrap_or("all") {
            "sevenDays" | "seven_days" => Self::SevenDays,
            "thirtyDays" | "thirty_days" => Self::ThirtyDays,
            _ => Self::All,
        }
    }

    fn includes(self, active_at_ms: u64, now_ms: u64) -> bool {
        let days = match self {
            Self::SevenDays => 7u64,
            Self::ThirtyDays => 30u64,
            Self::All => return true,
        };
        active_at_ms < now_ms.saturating_sub(days * 86_400_000)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SnapshotCandidate {
    pub session_id: String,
    pub name: String,
    pub active_at: u64,
    pub revision: String,
    #[serde(default)]
    pub removed: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceStorageUsage {
    pub workspace_id: String,
    pub name: String,
    pub location: String,
    pub bytes: u64,
    pub shared_bytes: u64,
    pub estimated_bytes: u64,
    pub removed_estimated_bytes: u64,
    pub skipped_sessions: usize,
    pub candidates: Vec<SnapshotCandidate>,
    pub warning: Option<String>,
    pub unverified_references: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SnapshotStorageOverview {
    pub total_bytes: u64,
    pub unidentified_bytes: u64,
    pub workspaces: Vec<WorkspaceStorageUsage>,
    pub scan_errors: Vec<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SnapshotCleanupResult {
    pub removed_sessions: usize,
    pub skipped_sessions: usize,
    pub freed_bytes: u64,
    pub errors: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionFileDiffStats {
    pub file_path: String,
    pub lines_added: usize,
    pub lines_removed: usize,
    pub approximate: bool,
    pub change_kind: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SnapshotOperationRecord {
    operation_id: String,
    session_id: String,
    turn_index: usize,
    seq_in_turn: usize,
    file_path: String,
    operation_type: String,
    tool_name: String,
    before_blob_id: Option<String>,
    after_blob_id: Option<String>,
    before_existed: bool,
    after_existed: bool,
    timestamp_secs: u64,
    timestamp_nanos: u32,
    lines_added: usize,
    lines_removed: usize,
    lines_modified: usize,
    #[serde(default)]
    accepted: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct SnapshotSessionRecord {
    session_id: String,
    updated_at_ms: u64,
    #[serde(default)]
    operations: Vec<SnapshotOperationRecord>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BaselineRecord {
    file_path: String,
    blob_id: Option<String>,
    existed: bool,
    updated_at_ms: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct WorkspaceSnapshotIndex {
    workspace_id: String,
    workspace_path: String,
    #[serde(default)]
    baselines: BTreeMap<String, BaselineRecord>,
    #[serde(default)]
    sessions: BTreeMap<String, SnapshotSessionRecord>,
}

struct SnapshotScope {
    workspace_key: String,
    workspace_id: String,
    workspace_path: String,
}

fn extract_snapshot_scope(req: &Value) -> SnapshotScope {
    let workspace_id = get_non_empty_str(req, &["workspaceId", "workspace_id"])
        .unwrap_or("")
        .to_string();
    let workspace_path = get_non_empty_str(req, &["workspacePath", "workspace_path"])
        .unwrap_or("")
        .to_string();
    let identity = if !workspace_id.is_empty() {
        workspace_id.clone()
    } else if !workspace_path.is_empty() {
        normalize_path_string(&workspace_path)
    } else {
        "default".to_string()
    };
    let effective_id = if workspace_id.is_empty() {
        identity.clone()
    } else {
        workspace_id
    };
    SnapshotScope {
        workspace_key: sanitize_path_key(&identity),
        workspace_id: effective_id,
        workspace_path,
    }
}

fn resolve_snapshot_disk_path(workspace_path: &str, file_path: &str) -> PathBuf {
    let p = Path::new(file_path);
    if p.is_absolute() || workspace_path.is_empty() {
        p.to_path_buf()
    } else {
        Path::new(workspace_path).join(p)
    }
}

fn first_changed_line(old_content: &str, new_content: &str) -> Option<usize> {
    let diff = compute_line_diff(old_content, new_content, &DiffOptions::default());
    for hunk in &diff.hunks {
        for line in &hunk.lines {
            if line.line_type != "context" {
                return line.new_line_number.or(line.old_line_number);
            }
        }
    }
    None
}

fn dir_size_bytes(dir: &Path) -> u64 {
    let mut total = 0u64;
    let mut stack = vec![dir.to_path_buf()];
    while let Some(cur) = stack.pop() {
        let Ok(entries) = fs::read_dir(&cur) else {
            continue;
        };
        for entry in entries.flatten() {
            let Ok(meta) = entry.metadata() else {
                continue;
            };
            if meta.is_file() {
                total = total.saturating_add(meta.len());
            } else if meta.is_dir() {
                stack.push(entry.path());
            }
        }
    }
    total
}

// ---------------------------------------------------------------------------
// Domain 4: Managed Worktree DTOs & git CLI helpers
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum WorktreeLifecycle {
    Managed,
    Permanent,
    External,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SessionExecutionTargetKind {
    Local,
    ManagedWorktree,
    ExistingWorktree,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionExecutionTarget {
    pub kind: SessionExecutionTargetKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_id: Option<String>,
    pub root_path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_commit: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifecycle: Option<WorktreeLifecycle>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorktreeSessionSummary {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_id: Option<String>,
    pub session_id: String,
    pub session_name: String,
    pub status: String,
    #[serde(default)]
    pub archived: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorktreeSummary {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_id: Option<String>,
    pub worktree_id: String,
    pub project_workspace_path: String,
    pub path: String,
    pub head: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    pub lifecycle: WorktreeLifecycle,
    pub is_main: bool,
    pub dirty: bool,
    pub locked: bool,
    pub missing: bool,
    pub has_unpublished_commits: bool,
    #[serde(default)]
    pub associated_session_count: usize,
    #[serde(default)]
    pub running_session_count: usize,
    #[serde(default)]
    pub sessions: Vec<WorktreeSessionSummary>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorktreeProjectSummary {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_workspace_id: Option<String>,
    pub project_workspace_path: String,
    pub worktrees: Vec<WorktreeSummary>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorktreeStatus {
    pub workspace_path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repository_root: Option<String>,
    pub is_git_repository: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_branch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detached_head: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub managed_worktree: Option<WorktreeSummary>,
    pub is_isolated: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorktreeCreateResult {
    pub worktree: WorktreeSummary,
    pub execution_target: SessionExecutionTarget,
    pub created: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorktreeMutationResult {
    pub worktree: WorktreeSummary,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorktreeRemoveResult {
    pub worktree_id: String,
    pub removed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorktreeSessionBindingResult {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_workspace_id: Option<String>,
    pub session_id: String,
    pub workspace_path: String,
    pub project_workspace_path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_id: Option<String>,
    pub execution_target: SessionExecutionTarget,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retained_worktree_path: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RegisteredWorktreeEntry {
    worktree_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    project_workspace_id: Option<String>,
    project_workspace_path: String,
    path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    base_ref: Option<String>,
    base_commit: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    branch: Option<String>,
    lifecycle: WorktreeLifecycle,
    created_at_ms: u64,
    #[serde(default)]
    session_ids: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WorktreeRegistryDocument {
    version: u32,
    #[serde(default)]
    entries: Vec<RegisteredWorktreeEntry>,
    #[serde(default)]
    request_receipts: HashMap<String, String>,
}

impl Default for WorktreeRegistryDocument {
    fn default() -> Self {
        Self {
            version: WORKTREE_REGISTRY_VERSION,
            entries: Vec::new(),
            request_receipts: HashMap::new(),
        }
    }
}

#[derive(Debug, Clone)]
struct PorcelainWorktree {
    path: String,
    head: String,
    branch: Option<String>,
    is_locked: bool,
    is_prunable: bool,
}

fn worktree_error_json(code: &str, message: impl Into<String>) -> String {
    serde_json::json!({
        "code": code,
        "message": message.into(),
    })
    .to_string()
}

fn sanitize_task_slug(raw: &str) -> String {
    let mut slug = String::new();
    let mut prev_dash = false;
    for ch in raw.trim().chars() {
        if ch.is_ascii_alphanumeric() {
            slug.push(ch.to_ascii_lowercase());
            prev_dash = false;
        } else if !prev_dash && !slug.is_empty() {
            slug.push('-');
            prev_dash = true;
        }
        if slug.len() >= 40 {
            break;
        }
    }
    slug.trim_matches('-').to_string()
}

struct GitOut {
    stdout: String,
    stderr: String,
    success: bool,
}

async fn run_git_async(dir: &Path, args: &[&str]) -> Result<GitOut, String> {
    let mut std_cmd = std::process::Command::new("git");
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        std_cmd.creation_flags(CREATE_NO_WINDOW);
    }
    std_cmd
        .current_dir(dir)
        .arg("-c")
        .arg("core.quotepath=false")
        .args(args)
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GCM_INTERACTIVE", "never")
        .env("LC_MESSAGES", "C");

    let mut cmd = Command::from(std_cmd);
    let output = cmd
        .output()
        .await
        .map_err(|err| worktree_error_json("git_failed", format!("Failed to spawn git: {err}")))?;

    Ok(GitOut {
        stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
        stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
        success: output.status.success(),
    })
}

fn parse_worktree_porcelain(stdout: &str) -> Vec<PorcelainWorktree> {
    let mut list = Vec::new();
    let mut current: Option<PorcelainWorktree> = None;

    // With --porcelain -z paths are literal (including spaces and newlines).
    for line in stdout.split('\0') {
        if line.is_empty() {
            if let Some(wt) = current.take() {
                list.push(wt);
            }
            continue;
        }
        if let Some(path) = line.strip_prefix("worktree ") {
            if let Some(wt) = current.take() {
                list.push(wt);
            }
            current = Some(PorcelainWorktree {
                path: path.to_string(),
                head: String::new(),
                branch: None,
                is_locked: false,
                is_prunable: false,
            });
        } else if let Some(wt) = current.as_mut() {
            if let Some(head) = line.strip_prefix("HEAD ") {
                wt.head = head.trim().to_string();
            } else if let Some(branch_ref) = line.strip_prefix("branch ") {
                let clean = branch_ref
                    .trim()
                    .strip_prefix("refs/heads/")
                    .unwrap_or(branch_ref.trim());
                wt.branch = Some(clean.to_string());
            } else if line == "locked" || line.starts_with("locked ") {
                wt.is_locked = true;
            } else if line == "prunable" || line.starts_with("prunable ") {
                wt.is_prunable = true;
            }
        }
    }

    if let Some(wt) = current {
        list.push(wt);
    }
    list
}

async fn live_git_worktrees(dir: &Path) -> Result<Vec<PorcelainWorktree>, String> {
    let out = run_git_async(dir, &["worktree", "list", "--porcelain", "-z"]).await?;
    if !out.success {
        return Err(worktree_error_json("git_failed", out.stderr.trim()));
    }
    Ok(parse_worktree_porcelain(&out.stdout))
}

async fn is_worktree_dirty(wt_path: &Path) -> bool {
    if !wt_path.exists() {
        return false;
    }
    match run_git_async(wt_path, &["status", "--porcelain"]).await {
        Ok(out) if out.success => !out.stdout.trim().is_empty(),
        _ => false,
    }
}

async fn git_branch_exists(repo_dir: &Path, branch: &str) -> bool {
    let ref_name = format!("refs/heads/{branch}");
    matches!(
        run_git_async(repo_dir, &["show-ref", "--verify", "--quiet", &ref_name]).await,
        Ok(out) if out.success
    )
}

async fn resolve_git_toplevel(dir: &Path) -> Result<String, String> {
    if !dir.exists() {
        return Err(worktree_error_json(
            "invalid_path",
            format!("Path does not exist: {}", dir.display()),
        ));
    }
    let out = run_git_async(dir, &["rev-parse", "--show-toplevel"]).await?;
    if !out.success {
        let diag = out.stderr.trim();
        let lower = diag.to_lowercase();
        if lower.contains("dubious ownership") {
            return Err(worktree_error_json("repository_untrusted", diag));
        }
        return Err(worktree_error_json(
            "not_git_repository",
            if diag.is_empty() {
                format!("Not a git repository: {}", dir.display())
            } else {
                diag.to_string()
            },
        ));
    }
    Ok(normalize_path_string(out.stdout.trim()))
}

// ---------------------------------------------------------------------------
// Domain 5: Token Usage Statistics DTOs & aggregation
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UsageGranularity {
    Hour,
    Day,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UsageStatisticsFilterKind {
    #[default]
    All,
    Provider,
    Model,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UsageAttributionStatus {
    Resolved,
    ConfigMissing,
    ConfigIdMissing,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UsageTrendPoint {
    #[serde(default)]
    pub total_tokens: u64,
    pub bucket: DateTime<Utc>,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub cache_read_tokens: u64,
    pub cache_write_tokens: u64,
    pub cache_hit_rate: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UsageStatistics {
    pub total_requests: u32,
    pub unknown_usage_requests: u32,
    pub failed_requests: u32,
    pub by_account: Vec<Value>,
    pub by_channel: Vec<UsageChannel>,
    #[serde(default)]
    pub by_assistant: Vec<UsageStatisticsEntry>,
    #[serde(default)]
    pub by_assistant_channel: Vec<UsageRoute>,
    #[serde(default)]
    pub unrouted_models: Vec<UsageStatisticsEntry>,
    #[serde(default)]
    pub main_tokens: u64,
    #[serde(default)]
    pub fresh_input_tokens: u64,
    #[serde(default)]
    pub total_sessions: usize,
    #[serde(default)]
    pub hour_of_day: [u64; 24],
    #[serde(default)]
    pub cache_hit_rate: Option<f64>,
    pub recent_attempts: Vec<Value>,
    pub attempts_truncated: bool,
    pub total_tokens: u64,
    pub total_input_tokens: u64,
    pub total_output_tokens: u64,
    pub total_cached_tokens: u64,
    pub total_cache_write_tokens: u64,
    pub total_cache_reported_input_tokens: u64,
    pub by_model: Vec<UsageStatisticsEntry>,
    pub by_group: Vec<UsageStatisticsEntry>,
    pub by_endpoint: Vec<UsageStatisticsEntry>,
    pub trend: Vec<UsageTrendPoint>,
    pub granularity: UsageGranularity,
}

struct ModelConfigMeta {
    name: String,
    provider: Option<String>,
    endpoint: Option<String>,
    enabled: bool,
    context_window: Option<u32>,
    input_limit: Option<u32>,
}

async fn load_configured_models_map(config_store: &ConfigStore) -> HashMap<String, ModelConfigMeta> {
    let mut map = HashMap::new();
    let Ok(models_val) = config_store.get_path(Some("ai.models")).await else {
        return map;
    };
    let Some(arr) = models_val.as_array() else {
        return map;
    };
    for entry in arr {
        let Some(id) = get_non_empty_str(entry, &["id"]) else {
            continue;
        };
        let name = get_non_empty_str(entry, &["name", "model_name", "modelName"])
            .unwrap_or(id)
            .to_string();
        let provider =
            get_non_empty_str(entry, &["provider", "providerName", "provider_name", "group"])
                .map(str::to_string);
        let endpoint =
            get_non_empty_str(entry, &["base_url", "baseUrl", "endpoint"]).map(str::to_string);
        let enabled = get_bool(entry, &["enabled"]).unwrap_or(true);
        let context_window =
            get_u64(entry, &["context_window", "contextWindow"]).and_then(|v| u32::try_from(v).ok());
        let input_limit =
            get_u64(entry, &["input_limit", "inputLimit"]).and_then(|v| u32::try_from(v).ok());
        map.insert(
            id.to_string(),
            ModelConfigMeta {
                name,
                provider,
                endpoint,
                enabled,
                context_window,
                input_limit,
            },
        );
    }
    map
}

// ---------------------------------------------------------------------------
// Unified Store: AiToolsStore
// ---------------------------------------------------------------------------

/// Thread-safe, atomically persisted store for the AI Tools & Developer Workflow
/// command pack (Model Pools, Snapshots, Managed Worktrees, Token Usage).
pub struct AiToolsStore {
    kernel: Option<std::sync::Weak<crate::kernel::DaemonKernelManager>>,
    base_dir: PathBuf,
    config_store: Arc<ConfigStore>,
    model_pool_lock: Mutex<()>,
    model_pool_health: Mutex<HashMap<String, MemberRuntimeHealth>>,
    snapshot_lock: Arc<Mutex<()>>,
    worktree_lock: Mutex<()>,
    token_ledger: Arc<std::sync::Mutex<token_ledger::Ledger>>,
}

impl AiToolsStore {
    /// Creates an isolated store rooted at `base_dir` sharing `config_store`.
    pub fn new(base_dir: PathBuf, config_store: Arc<ConfigStore>) -> Self {
        Self {
            kernel: None,
            token_ledger: Arc::new(std::sync::Mutex::new(token_ledger::Ledger::new(base_dir.clone()))),
            base_dir,
            config_store,
            model_pool_lock: Mutex::new(()),
            model_pool_health: Mutex::new(HashMap::new()),
            snapshot_lock: Arc::new(Mutex::new(())),
            worktree_lock: Mutex::new(()),
        }
    }

    pub(crate) fn with_kernel(mut self, kernel: Arc<crate::kernel::DaemonKernelManager>) -> Self {
        self.kernel = Some(Arc::downgrade(&kernel));
        self
    }

    /// Creates a store resolved from `FLINT_DATA_DIR` / OS defaults, sharing `config_store`.
    pub fn from_env(config_store: Arc<ConfigStore>) -> Self {
        Self::new(resolve_flint_data_dir(), config_store)
    }

    pub fn base_dir(&self) -> &Path {
        &self.base_dir
    }

    fn model_pools_path(&self) -> PathBuf {
        self.base_dir.join("model_pools.json")
    }

    fn session_targets_path(&self) -> PathBuf {
        self.base_dir.join("model_pool_targets.json")
    }

    /// Check the checkout Git actually registered, not a cached managed-worktree row or a
    /// branch-name convention. An unborn/missing checkout cannot prove isolation.
    async fn isolated_checkout_branch(&self, req: &Value) -> Result<Option<String>, String> {
        let id = get_non_empty_str(req, &["workspaceId", "workspace_id"]);
        let path = get_non_empty_str(req, &["workspacePath", "workspace_path"]);
        if get_non_empty_str(req, &["remoteConnectionId", "remote_connection_id"]).is_some()
            || get_non_empty_str(req, &["remoteSshHost", "remote_ssh_host"]).is_some()
        {
            return Err("Git isolation must be checked on the remote workspace host".into());
        }
        if id.is_none() && path.is_none() {
            return Err("A workspace ID or absolute workspace path is required".into());
        }

        let roots = crate::config::FlintStorageRoots::from_user_root(self.base_dir.clone());
        let catalog = tokio::task::spawn_blocking(move || {
            crate::workspace::WorkspaceStore::with_roots(roots)
        })
        .await
        .map_err(|err| format!("Cannot resolve workspace binding: {err}"))?;
        let binding = match id {
            Some(id) => Some(
                catalog
                    .find_workspace_any(id)
                    .await
                    .ok_or("Workspace ID is not registered")?,
            ),
            None => {
                catalog
                    .find_workspace_by_path(path.unwrap_or_default())
                    .await
            }
        };
        let root = match binding {
            Some(ws) if ws.workspace_kind == "remote" => {
                return Err("Git isolation must be checked on the remote workspace host".into());
            }
            Some(ws) => {
                if path.is_some_and(|p| !paths_equal(p, &ws.root_path)) {
                    return Err("Workspace path does not match its registered ID".into());
                }
                ws.root_path
            }
            None => path.unwrap_or_default().to_owned(),
        };
        let dir = Path::new(&root);
        if !dir.is_absolute() || !dir.is_dir() {
            return Err("The local workspace directory is missing or not absolute".into());
        }
        let top = resolve_git_toplevel(dir).await?;
        let checkout =
            fs::canonicalize(&top).map_err(|err| format!("Cannot resolve checkout: {err}"))?;
        if !fs::canonicalize(dir).is_ok_and(|workspace| workspace.starts_with(checkout)) {
            return Err("Git resolved a checkout outside the requested workspace".into());
        }
        let trees = live_git_worktrees(dir).await?;
        let (index, current) = trees
            .iter()
            .enumerate()
            .find(|(_, tree)| paths_equal(&tree.path, &top))
            .ok_or("Git did not list this checkout as a worktree")?;
        if index == 0 {
            return Err("The workspace uses the primary checkout, not a linked worktree".into());
        }
        if current.is_prunable || current.head.trim_matches('0').is_empty() {
            return Err("The linked worktree has no live HEAD".into());
        }
        if let Some(branch) = &current.branch {
            if trees
                .iter()
                .filter(|tree| tree.branch.as_ref() == Some(branch))
                .count()
                != 1
            {
                return Err(format!(
                    "Branch '{branch}' is checked out in multiple worktrees"
                ));
            }
        }
        Ok(current.branch.clone())
    }

    fn snapshots_root_dir(&self) -> PathBuf {
        self.base_dir.join("snapshots")
    }

    fn snapshot_workspace_dir(&self, workspace_key: &str) -> PathBuf {
        self.snapshots_root_dir().join(workspace_key)
    }

    fn snapshot_index_path(&self, workspace_key: &str) -> PathBuf {
        self.snapshot_workspace_dir(workspace_key).join("index.json")
    }

    fn snapshot_blobs_dir(&self, workspace_key: &str) -> PathBuf {
        self.snapshot_workspace_dir(workspace_key).join("blobs")
    }

    fn worktrees_root_dir(&self) -> PathBuf {
        self.base_dir.join("worktrees")
    }

    fn worktree_registry_path(&self) -> PathBuf {
        self.worktrees_root_dir().join("registry.json")
    }

    fn worktree_checkouts_dir(&self) -> PathBuf {
        self.worktrees_root_dir().join("checkouts")
    }


    // ---- Model Pool operations ----

    async fn read_model_pool_document(&self) -> Result<ModelPoolDocument, String> {
        if let Ok(val) = self.config_store.get_path(Some("ai.model_pools")).await {
            let doc: ModelPoolDocument = serde_json::from_value(val)
                .map_err(|err| format!("Invalid ai.model_pools config: {err}"))?;
            if doc.version != MODEL_POOL_DOCUMENT_VERSION {
                return Err(format!(
                    "Unsupported model pool document version: {}",
                    doc.version
                ));
            }
            return Ok(doc);
        }
        let path = self.model_pools_path();
        if path.exists() {
            let content = fs::read_to_string(&path)
                .map_err(|err| format!("Failed to read model pools file: {err}"))?;
            let doc: ModelPoolDocument = serde_json::from_str(&content)
                .map_err(|err| format!("Failed to parse model pools file: {err}"))?;
            if doc.version != MODEL_POOL_DOCUMENT_VERSION {
                return Err(format!(
                    "Unsupported model pool document version: {}",
                    doc.version
                ));
            }
            return Ok(doc);
        }
        Ok(ModelPoolDocument::default())
    }

    async fn persist_model_pool_document(
        &self,
        doc: &ModelPoolDocument,
        events: &DaemonEventBus,
    ) -> Result<(), String> {
        let doc_val = serialize_json(doc, "model pool document")?;
        atomic_write_json(&self.model_pools_path(), &doc_val)?;
        self.config_store
            .set_path("ai.model_pools", doc_val, events)
            .await?;
        Ok(())
    }

    pub async fn get_model_pools(&self) -> Result<ModelPoolDocument, String> {
        let _guard = self.model_pool_lock.lock().await;
        self.read_model_pool_document().await
    }

    pub async fn get_model_pool(&self, pool_id: &str) -> Result<ModelPoolDefinition, String> {
        let _guard = self.model_pool_lock.lock().await;
        let doc = self.read_model_pool_document().await?;
        doc.get_pool(pool_id)
    }

    pub async fn save_model_pool(
        &self,
        mut pool: ModelPoolDefinition,
        events: &DaemonEventBus,
    ) -> Result<ModelPoolDocument, String> {
        let _guard = self.model_pool_lock.lock().await;
        let mut doc = self.read_model_pool_document().await?;
        let creating = pool.id.trim().is_empty();

        if creating {
            loop {
                let candidate = generate_pool_id();
                if !doc
                    .pools
                    .iter()
                    .any(|v| v.get("id").and_then(Value::as_str) == Some(candidate.as_str()))
                {
                    pool.id = candidate;
                    break;
                }
            }
        }
        pool.validate()?;

        let indices: Vec<usize> = doc
            .pools
            .iter()
            .enumerate()
            .filter(|(_, v)| v.get("id").and_then(Value::as_str) == Some(pool.id.as_str()))
            .map(|(i, _)| i)
            .collect();

        if indices.len() > 1 {
            return Err(format!("Duplicate model pool ID: {}", pool.id));
        }
        if !creating && indices.is_empty() {
            return Err(format!("Model pool no longer exists: {}", pool.id));
        }

        if let Some(&idx) = indices.first() {
            if let Ok(old) = serde_json::from_value::<ModelPoolDefinition>(doc.pools[idx].clone()) {
                for (k, v) in old.extensions {
                    pool.extensions.entry(k).or_insert(v);
                }
            }
            let encoded = serialize_json(&pool, "model pool")?;
            doc.pools[idx] = encoded;
        } else {
            let encoded = serialize_json(&pool, "model pool")?;
            doc.pools.push(encoded);
        }

        self.persist_model_pool_document(&doc, events).await?;
        events.emit(
            "model_pool://changed",
            serde_json::json!({
                "action": if creating { "created" } else { "updated" },
                "poolId": pool.id,
            }),
        );
        Ok(doc)
    }

    pub async fn delete_model_pool(
        &self,
        pool_id: &str,
        events: &DaemonEventBus,
    ) -> Result<ModelPoolDocument, String> {
        let _guard = self.model_pool_lock.lock().await;
        let mut doc = self.read_model_pool_document().await?;
        doc.pools
            .retain(|v| v.get("id").and_then(Value::as_str) != Some(pool_id));
        self.persist_model_pool_document(&doc, events).await?;
        events.emit(
            "model_pool://changed",
            serde_json::json!({
                "action": "deleted",
                "poolId": pool_id,
            }),
        );
        Ok(doc)
    }

    pub async fn set_default_model_selection(
        &self,
        selection: ModelSelection,
        events: &DaemonEventBus,
    ) -> Result<ModelSelection, String> {
        let _guard = self.model_pool_lock.lock().await;
        if let ModelSelection::Pool { ref pool_id } = selection {
            let doc = self.read_model_pool_document().await?;
            let _ = doc.get_pool(pool_id)?;
        }
        let val = serialize_json(&selection, "model selection")?;
        self.config_store
            .set_path("ai.agent_model_selections.mode", val.clone(), events)
            .await?;
        events.emit(
            "model_pool://changed",
            serde_json::json!({
                "action": "default_updated",
                "selection": val,
            }),
        );
        Ok(selection)
    }

    pub async fn get_model_pool_status(
        &self,
        pool_id: &str,
    ) -> Result<Vec<ModelPoolMemberStatus>, String> {
        let pool = self.get_model_pool(pool_id).await?;
        let configured = load_configured_models_map(&self.config_store).await;
        let has_model_catalog = !configured.is_empty();
        let health = self.model_pool_health.lock().await;
        let now = now_unix_millis();

        let mut statuses = Vec::with_capacity(pool.member_model_ids.len());
        for model_id in &pool.member_model_ids {
            let meta = configured.get(model_id);
            let context_budget = meta.and_then(|m| {
                m.context_window.map(|cw| ModelPoolContextBudget {
                    context_window: cw,
                    input_limit: m.input_limit.unwrap_or(cw),
                })
            });

            let (status, reason, retry_at_ms) = if let Some(m) = meta {
                if !m.enabled {
                    (
                        ModelPoolHealthStatus::Disabled,
                        Some("Model configuration is disabled".to_string()),
                        None,
                    )
                } else if let Some(rt) = health.get(model_id) {
                    if rt.status == ModelPoolHealthStatus::CoolingDown
                        && rt.retry_at_ms.is_some_and(|t| t <= now)
                    {
                        (ModelPoolHealthStatus::Available, None, None)
                    } else {
                        (rt.status, rt.reason.clone(), rt.retry_at_ms)
                    }
                } else {
                    (ModelPoolHealthStatus::Available, None, None)
                }
            } else if has_model_catalog {
                (
                    ModelPoolHealthStatus::Missing,
                    Some(format!("Model configuration not found: {model_id}")),
                    None,
                )
            } else if let Some(rt) = health.get(model_id) {
                (rt.status, rt.reason.clone(), rt.retry_at_ms)
            } else {
                (ModelPoolHealthStatus::Unverified, None, None)
            };

            statuses.push(ModelPoolMemberStatus {
                model_id: model_id.clone(),
                status,
                reason,
                retry_at_ms,
                context_budget,
            });
        }
        Ok(statuses)
    }

    pub async fn retry_model_pool_member(
        &self,
        model_id: &str,
        events: &DaemonEventBus,
    ) -> Result<(), String> {
        if model_id.trim().is_empty() {
            return Err("modelId is required".to_string());
        }
        {
            let mut health = self.model_pool_health.lock().await;
            health.insert(
                model_id.to_string(),
                MemberRuntimeHealth {
                    status: ModelPoolHealthStatus::Available,
                    reason: None,
                    retry_at_ms: None,
                },
            );
        }
        events.emit(
            "model_pool://status_changed",
            serde_json::json!({
                "modelId": model_id,
                "status": "available",
            }),
        );
        Ok(())
    }

    async fn get_session_model_target(
        &self,
        scope: crate::sessions::SessionScope,
        session_id: &str,
    ) -> Result<SessionModelTarget, String> {
        if session_id.trim().is_empty() {
            return Err("sessionId is required".to_string());
        }
        if let Some(kernel) = self.kernel.as_ref().and_then(std::sync::Weak::upgrade) {
            return kernel.read_native_model_target(scope, session_id).await;
        }
        let _guard = self.model_pool_lock.lock().await;
        let targets: HashMap<String, SessionModelTarget> =
            read_json_or_default(&self.session_targets_path());
        if let Some(existing) = targets.get(session_id) {
            return Ok(existing.clone());
        }
        let default_selection = self
            .config_store
            .get_path(Some("ai.agent_model_selections.mode"))
            .await
            .ok()
            .and_then(|v| serde_json::from_value::<ModelSelection>(v).ok())
            .unwrap_or(ModelSelection::Model {
                model_ref: "primary".to_string(),
            });
        Ok(SessionModelTarget {
            session_id: session_id.to_string(),
            selection: default_selection,
            reasoning_model_id: None,
            reasoning_preset: None,
            binding: None,
        })
    }

    async fn update_session_model_target(
        &self,
        scope: crate::sessions::SessionScope,
        session_id: &str,
        selection: ModelSelection,
        reasoning_preset: Option<String>,
        events: &DaemonEventBus,
    ) -> Result<SessionModelTarget, String> {
        if session_id.trim().is_empty() {
            return Err("sessionId is required".to_string());
        }
        let _guard = self.model_pool_lock.lock().await;
        let binding = match &selection {
            ModelSelection::Pool { pool_id } => {
                let doc = self.read_model_pool_document().await?;
                let pool = doc.get_pool(pool_id)?;
                pool.member_model_ids.first().map(|first_member| ModelPoolBinding {
                    pool_id: pool.id.clone(),
                    model_id: first_member.clone(),
                    configuration_fingerprint: pool_fingerprint(&pool),
                    generation: 1,
                })
            }
            ModelSelection::Model { model_ref } => {
                if model_ref.trim().is_empty() {
                    return Err("model_ref must not be empty".to_string());
                }
                None
            }
        };

        if matches!(&selection, ModelSelection::Pool { .. }) && reasoning_preset.is_some() {
            return Err("A fixed-model reasoning override cannot be applied to a model pool".into());
        }
        if let Some(kernel) = self.kernel.as_ref().and_then(std::sync::Weak::upgrade) {
            let fixed = match &selection {
                ModelSelection::Model { model_ref } => model_ref.clone(),
                ModelSelection::Pool { .. } => binding
                    .as_ref()
                    .ok_or("Model pool has no members")?
                    .model_id
                    .clone(),
            };
            let receipt = kernel
                .update_scoped_model_selection(
                    scope,
                    session_id,
                    &fixed,
                    crate::kernel::SelectionGuard {
                        require_target: true,
                        ..Default::default()
                    },
                    Some(reasoning_preset),
                    None,
                    binding,
                    Some(events),
                )
                .await?;
            let target = SessionModelTarget {
                session_id: session_id.to_owned(),
                selection,
                reasoning_model_id: receipt["reasoningModelId"].as_str().map(str::to_owned),
                reasoning_preset: receipt["reasoningPreset"].as_str().map(str::to_owned),
                binding: serde_json::from_value(receipt["modelPoolBinding"].clone())
                    .map_err(|e| e.to_string())?,
            };
            events.emit(
                "model_pool://target_changed",
                serialize_json(&target, "session model target")?,
            );
            return Ok(target);
        }

        let mut targets: HashMap<String, SessionModelTarget> =
            read_json_or_default(&self.session_targets_path());
        let target = SessionModelTarget {
            session_id: session_id.to_string(),
            selection,
            reasoning_model_id: None,
            reasoning_preset,
            binding,
        };
        targets.insert(session_id.to_string(), target.clone());
        let encoded = serialize_json(&targets, "session model targets")?;
        atomic_write_json(&self.session_targets_path(), &encoded)?;

        events.emit(
            "model_pool://target_changed",
            serialize_json(&target, "session model target")?,
        );
        Ok(target)
    }

    // ---- Snapshot operations ----

    async fn with_snapshot_blocking<F, R>(self: &Arc<Self>, f: F) -> Result<R, String>
    where
        F: FnOnce(&AiToolsStore) -> Result<R, String> + Send + 'static,
        R: Send + 'static,
    {
        let guard = self.snapshot_lock.clone().lock_owned().await;
        let store = Arc::clone(self);
        tokio::task::spawn_blocking(move || {
            // Losing the RPC waiter does not cancel a blocking filesystem transaction.
            let _guard = guard;
            f(&store)
        })
            .await
            .map_err(|err| format!("Snapshot blocking task failed: {err}"))?
    }

    fn load_snapshot_index(&self, scope: &SnapshotScope) -> WorkspaceSnapshotIndex {
        let mut idx: WorkspaceSnapshotIndex =
            read_json_or_default(&self.snapshot_index_path(&scope.workspace_key));
        if idx.workspace_id.is_empty() {
            idx.workspace_id = scope.workspace_id.clone();
        }
        if idx.workspace_path.is_empty() && !scope.workspace_path.is_empty() {
            idx.workspace_path = scope.workspace_path.clone();
        }
        idx
    }

    fn save_snapshot_index(
        &self,
        scope: &SnapshotScope,
        index: &WorkspaceSnapshotIndex,
    ) -> Result<(), String> {
        let val = serialize_json(index, "snapshot index")?;
        atomic_write_json(&self.snapshot_index_path(&scope.workspace_key), &val)
    }

    fn write_snapshot_blob(&self, workspace_key: &str, content: &str) -> Result<String, String> {
        let blob_id = format!("blob-{}", Uuid::new_v4().simple());
        let blob_path = self.snapshot_blobs_dir(workspace_key).join(format!("{blob_id}.dat"));
        atomic_write_bytes(&blob_path, content.as_bytes())?;
        Ok(blob_id)
    }

    fn read_snapshot_blob(&self, workspace_key: &str, blob_id: Option<&str>) -> String {
        let Some(id) = blob_id else {
            return String::new();
        };
        let blob_path = self.snapshot_blobs_dir(workspace_key).join(format!("{id}.dat"));
        fs::read_to_string(blob_path).unwrap_or_default()
    }

    fn prune_unreferenced_blobs(&self, workspace_key: &str, index: &WorkspaceSnapshotIndex) {
        let mut referenced = HashSet::new();
        for baseline in index.baselines.values() {
            if let Some(id) = baseline.blob_id.as_deref() {
                referenced.insert(id.to_string());
            }
        }
        for session in index.sessions.values() {
            for op in &session.operations {
                if let Some(id) = op.before_blob_id.as_deref() {
                    referenced.insert(id.to_string());
                }
                if let Some(id) = op.after_blob_id.as_deref() {
                    referenced.insert(id.to_string());
                }
            }
        }
        let blobs_dir = self.snapshot_blobs_dir(workspace_key);
        let Ok(entries) = fs::read_dir(&blobs_dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if let Some(stem) = path.file_stem().and_then(|s| s.to_str()) {
                if !referenced.contains(stem) {
                    let _ = fs::remove_file(path);
                }
            }
        }
    }

    fn restore_file_state(
        &self,
        workspace_key: &str,
        workspace_path: &str,
        file_path: &str,
        existed: bool,
        blob_id: Option<&str>,
    ) -> Result<(), String> {
        let disk_path = resolve_snapshot_disk_path(workspace_path, file_path);
        if existed {
            let content = self.read_snapshot_blob(workspace_key, blob_id);
            atomic_write_bytes(&disk_path, content.as_bytes())
        } else if disk_path.exists() {
            fs::remove_file(&disk_path)
                .map_err(|err| format!("Failed to remove file '{}': {err}", disk_path.display()))
        } else {
            Ok(())
        }
    }

    async fn handle_create_file_snapshot(
        self: &Arc<Self>,
        req: &Value,
        events: &DaemonEventBus,
    ) -> Result<Value, String> {
        let scope = extract_snapshot_scope(req);
        let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
            .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?
            .to_string();
        let file_path = get_non_empty_str(req, &["filePath", "file_path"])
            .ok_or_else(|| "Missing 'filePath' parameter".to_string())?
            .to_string();
        let turn_index = get_usize(req, &["turnIndex", "turn_index"]).unwrap_or(0);
        let tool_name = get_non_empty_str(req, &["toolName", "tool_name"])
            .unwrap_or("Edit")
            .to_string();
        let apply_to_disk = get_bool(req, &["applyToDisk", "apply_to_disk"]).unwrap_or(false);
        let explicit_before = get_str(req, &["beforeContent", "before_content"]).map(str::to_string);
        let explicit_before_existed = get_bool(req, &["beforeExisted", "before_existed"]);
        let explicit_after =
            get_str(req, &["afterContent", "after_content", "content"]).map(str::to_string);
        let explicit_after_existed = get_bool(req, &["afterExisted", "after_existed"]);
        let explicit_op_type =
            get_non_empty_str(req, &["operationType", "operation_type"]).map(str::to_string);
        let explicit_op_id =
            get_non_empty_str(req, &["operationId", "operation_id"]).map(str::to_string);

        let payload = self
            .with_snapshot_blocking(move |store| {
                let mut index = store.load_snapshot_index(&scope);
                let disk_path = resolve_snapshot_disk_path(&index.workspace_path, &file_path);

                let (before_existed, before_content) = if let Some(before) = explicit_before {
                    (explicit_before_existed.unwrap_or(true), before)
                } else if disk_path.exists() {
                    let text = fs::read_to_string(&disk_path).unwrap_or_default();
                    (true, text)
                } else {
                    (false, String::new())
                };

                let (after_existed, after_content) = if let Some(after) = explicit_after {
                    (explicit_after_existed.unwrap_or(true), after)
                } else if disk_path.exists() {
                    let text = fs::read_to_string(&disk_path).unwrap_or_default();
                    (true, text)
                } else {
                    (false, String::new())
                };

                if apply_to_disk {
                    if after_existed {
                        atomic_write_bytes(&disk_path, after_content.as_bytes())?;
                    } else if disk_path.exists() {
                        fs::remove_file(&disk_path).map_err(|err| {
                            format!("Failed to delete file '{}': {err}", disk_path.display())
                        })?;
                    }
                }

                let before_blob_id = if before_existed {
                    Some(store.write_snapshot_blob(&scope.workspace_key, &before_content)?)
                } else {
                    None
                };
                let after_blob_id = if after_existed {
                    Some(store.write_snapshot_blob(&scope.workspace_key, &after_content)?)
                } else {
                    None
                };

                let operation_type = explicit_op_type.unwrap_or_else(|| {
                    match (before_existed, after_existed) {
                        (false, true) => "create".to_string(),
                        (true, false) => "delete".to_string(),
                        _ => "modify".to_string(),
                    }
                });

                let diff =
                    compute_line_diff(&before_content, &after_content, &DiffOptions::default());
                let (ts_secs, ts_nanos) = now_system_timestamp();
                let now_ms = now_unix_millis();

                index
                    .baselines
                    .entry(file_path.clone())
                    .or_insert_with(|| BaselineRecord {
                        file_path: file_path.clone(),
                        blob_id: before_blob_id.clone(),
                        existed: before_existed,
                        updated_at_ms: now_ms,
                    });

                let session_entry = index
                    .sessions
                    .entry(session_id.clone())
                    .or_insert_with(|| SnapshotSessionRecord {
                        session_id: session_id.clone(),
                        updated_at_ms: now_ms,
                        operations: Vec::new(),
                    });
                session_entry.updated_at_ms = now_ms;

                let seq_in_turn = session_entry
                    .operations
                    .iter()
                    .filter(|op| op.turn_index == turn_index)
                    .count();
                let operation_id = explicit_op_id
                    .unwrap_or_else(|| format!("op-{}", Uuid::new_v4().simple()));

                let op = SnapshotOperationRecord {
                    operation_id: operation_id.clone(),
                    session_id: session_id.clone(),
                    turn_index,
                    seq_in_turn,
                    file_path: file_path.clone(),
                    operation_type: operation_type.clone(),
                    tool_name: tool_name.clone(),
                    before_blob_id,
                    after_blob_id,
                    before_existed,
                    after_existed,
                    timestamp_secs: ts_secs,
                    timestamp_nanos: ts_nanos,
                    lines_added: diff.additions,
                    lines_removed: diff.deletions,
                    lines_modified: diff.hunks.len(),
                    accepted: false,
                };
                session_entry.operations.push(op);
                store.save_snapshot_index(&scope, &index)?;

                Ok(serde_json::json!({
                    "operationId": operation_id,
                    "sessionId": session_id,
                    "turnIndex": turn_index,
                    "seqInTurn": seq_in_turn,
                    "filePath": file_path,
                    "operationType": operation_type,
                    "toolName": tool_name,
                    "linesAdded": diff.additions,
                    "linesRemoved": diff.deletions,
                }))
            })
            .await?;

        events.emit("snapshot://recorded", payload.clone());
        Ok(payload)
    }

    // ---- Worktree operations ----

    async fn load_worktree_registry_async(&self) -> Result<WorktreeRegistryDocument, String> {
        let path = self.worktree_registry_path();
        tokio::task::spawn_blocking(move || read_json_or_default(&path))
            .await
            .map_err(|err| format!("Worktree registry read task failed: {err}"))
    }

    async fn save_worktree_registry_async(
        &self,
        doc: &WorktreeRegistryDocument,
    ) -> Result<(), String> {
        let path = self.worktree_registry_path();
        let val = serialize_json(doc, "worktree registry")?;
        tokio::task::spawn_blocking(move || atomic_write_json(&path, &val))
            .await
            .map_err(|err| format!("Worktree registry write task failed: {err}"))?
    }

    async fn build_worktree_summaries(
        &self,
        repo_root: &str,
        registry: &WorktreeRegistryDocument,
    ) -> Result<Vec<WorktreeSummary>, String> {
        let live = live_git_worktrees(Path::new(repo_root)).await?;
        let mut summaries = Vec::new();
        let mut seen_ids = HashSet::new();

        for (idx, wt) in live.iter().enumerate() {
            let norm_path = normalize_path_string(&wt.path);
            // `git worktree list --porcelain` always lists the primary worktree first.
            let is_main = idx == 0;
            let reg = registry
                .entries
                .iter()
                .find(|e| paths_equal(&e.path, &norm_path));

            let worktree_id = if let Some(entry) = reg {
                seen_ids.insert(entry.worktree_id.clone());
                entry.worktree_id.clone()
            } else if is_main {
                format!("main-{}", sanitize_path_key(&norm_path))
            } else {
                format!("ext-{}", sanitize_path_key(&norm_path))
            };

            let lifecycle = if let Some(entry) = reg {
                entry.lifecycle
            } else {
                WorktreeLifecycle::External
            };

            let missing = !Path::new(&wt.path).exists();
            let dirty = if missing {
                false
            } else {
                is_worktree_dirty(Path::new(&wt.path)).await
            };

            let sessions: Vec<WorktreeSessionSummary> = reg
                .map(|e| {
                    e.session_ids
                        .iter()
                        .map(|sid| WorktreeSessionSummary {
                            workspace_id: e.project_workspace_id.clone(),
                            session_id: sid.clone(),
                            session_name: sid.clone(),
                            status: "idle".to_string(),
                            archived: false,
                        })
                        .collect()
                })
                .unwrap_or_default();

            summaries.push(WorktreeSummary {
                workspace_id: reg.and_then(|e| e.project_workspace_id.clone()),
                worktree_id,
                project_workspace_path: repo_root.to_string(),
                path: norm_path,
                head: wt.head.clone(),
                branch: wt.branch.clone(),
                lifecycle,
                is_main,
                dirty,
                locked: wt.is_locked,
                missing: missing || wt.is_prunable,
                has_unpublished_commits: false,
                associated_session_count: sessions.len(),
                running_session_count: 0,
                sessions,
            });
        }

        // Include registered managed worktrees whose directory was manually deleted.
        for entry in &registry.entries {
            if paths_equal(&entry.project_workspace_path, repo_root)
                && !seen_ids.contains(&entry.worktree_id)
            {
                let sessions: Vec<WorktreeSessionSummary> = entry
                    .session_ids
                    .iter()
                    .map(|sid| WorktreeSessionSummary {
                        workspace_id: entry.project_workspace_id.clone(),
                        session_id: sid.clone(),
                        session_name: sid.clone(),
                        status: "idle".to_string(),
                        archived: false,
                    })
                    .collect();
                summaries.push(WorktreeSummary {
                    workspace_id: entry.project_workspace_id.clone(),
                    worktree_id: entry.worktree_id.clone(),
                    project_workspace_path: repo_root.to_string(),
                    path: entry.path.clone(),
                    head: entry.base_commit.clone(),
                    branch: entry.branch.clone(),
                    lifecycle: entry.lifecycle,
                    is_main: false,
                    dirty: false,
                    locked: false,
                    missing: true,
                    has_unpublished_commits: false,
                    associated_session_count: sessions.len(),
                    running_session_count: 0,
                    sessions,
                });
            }
        }

        Ok(summaries)
    }

    async fn create_managed_worktree(
        &self,
        req: &Value,
        events: &DaemonEventBus,
    ) -> Result<WorktreeCreateResult, String> {
        let project_path_raw = get_non_empty_str(
            req,
            &[
                "projectWorkspacePath",
                "project_workspace_path",
                "repositoryPath",
                "path",
            ],
        )
        .ok_or_else(|| {
            worktree_error_json(
                "invalid_path",
                "Missing 'projectWorkspacePath' parameter",
            )
        })?;
        let project_workspace_id =
            get_non_empty_str(req, &["projectWorkspaceId", "project_workspace_id"])
                .map(str::to_string);
        let request_id = get_non_empty_str(req, &["requestId", "request_id"]).map(str::to_string);
        let base_ref = get_non_empty_str(req, &["baseRef", "base_ref"]).map(str::to_string);
        let task_slug = get_non_empty_str(req, &["taskSlug", "task_slug"]).map(str::to_string);

        let repo_root = resolve_git_toplevel(Path::new(project_path_raw)).await?;
        let _guard = self.worktree_lock.lock().await;
        let mut registry = self.load_worktree_registry_async().await?;

        // Idempotent replay when requestId already created a worktree.
        if let Some(ref rid) = request_id {
            if let Some(existing_id) = registry.request_receipts.get(rid).cloned() {
                if let Some(existing_entry) = registry
                    .entries
                    .iter()
                    .find(|e| e.worktree_id == existing_id)
                {
                    let summaries = self.build_worktree_summaries(&repo_root, &registry).await?;
                    if let Some(wt) = summaries.into_iter().find(|w| w.worktree_id == existing_id) {
                        let execution_target = SessionExecutionTarget {
                            kind: SessionExecutionTargetKind::ManagedWorktree,
                            worktree_id: Some(wt.worktree_id.clone()),
                            root_path: wt.path.clone(),
                            base_ref: existing_entry.base_ref.clone(),
                            base_commit: Some(existing_entry.base_commit.clone()),
                            branch: wt.branch.clone(),
                            lifecycle: Some(wt.lifecycle),
                        };
                        return Ok(WorktreeCreateResult {
                            worktree: wt,
                            execution_target,
                            created: false,
                        });
                    }
                }
            }
        }

        let target_ref = base_ref.as_deref().unwrap_or("HEAD");
        let commit_out = run_git_async(Path::new(&repo_root), &["rev-parse", target_ref]).await?;
        if !commit_out.success {
            let code = if target_ref == "HEAD" {
                "unborn_repo"
            } else {
                "invalid_base_ref"
            };
            return Err(worktree_error_json(
                code,
                format!("Cannot resolve base ref '{target_ref}': {}", commit_out.stderr.trim()),
            ));
        }
        let base_commit = commit_out.stdout.trim().to_string();

        let worktree_id = format!("wt-{}", &Uuid::new_v4().simple().to_string()[..8]);
        let checkouts_dir = self.worktree_checkouts_dir();
        let checkout_dir = checkouts_dir.join(&worktree_id);
        tokio::task::spawn_blocking(move || fs::create_dir_all(&checkouts_dir))
            .await
            .map_err(|err| {
                worktree_error_json("io_failed", format!("Failed to prepare worktrees directory: {err}"))
            })?
            .map_err(|err| {
                worktree_error_json(
                    "io_failed",
                    format!("Failed to prepare worktrees directory: {err}"),
                )
            })?;
        let checkout_str = checkout_dir.to_string_lossy().into_owned();

        let mut created_branch: Option<String> = None;
        let add_out = if let Some(ref slug_raw) = task_slug {
            let slug = sanitize_task_slug(slug_raw);
            let base_branch = if slug.is_empty() {
                format!("flint/{worktree_id}")
            } else {
                format!("flint/{slug}")
            };
            let mut candidate = base_branch.clone();
            let mut suffix = 2usize;
            while git_branch_exists(Path::new(&repo_root), &candidate).await {
                candidate = format!("{base_branch}-{suffix}");
                suffix += 1;
            }
            created_branch = Some(candidate.clone());
            run_git_async(
                Path::new(&repo_root),
                &["worktree", "add", "-b", &candidate, &checkout_str, &base_commit],
            )
            .await?
        } else {
            run_git_async(
                Path::new(&repo_root),
                &["worktree", "add", "--detach", &checkout_str, &base_commit],
            )
            .await?
        };

        if !add_out.success {
            return Err(worktree_error_json(
                "git_failed",
                format!("git worktree add failed: {}", add_out.stderr.trim()),
            ));
        }

        let norm_checkout = normalize_path_string(&checkout_str);
        registry.entries.push(RegisteredWorktreeEntry {
            worktree_id: worktree_id.clone(),
            project_workspace_id,
            project_workspace_path: repo_root.clone(),
            path: norm_checkout,
            base_ref: base_ref.clone(),
            base_commit: base_commit.clone(),
            branch: created_branch.clone(),
            lifecycle: WorktreeLifecycle::Managed,
            created_at_ms: now_unix_millis(),
            session_ids: Vec::new(),
        });
        if let Some(rid) = request_id {
            registry.request_receipts.insert(rid, worktree_id.clone());
        }
        self.save_worktree_registry_async(&registry).await?;

        let summaries = self.build_worktree_summaries(&repo_root, &registry).await?;
        let worktree = summaries
            .into_iter()
            .find(|w| w.worktree_id == worktree_id)
            .ok_or_else(|| {
                worktree_error_json(
                    "worktree_not_found",
                    format!("Created worktree '{worktree_id}' not found in git list"),
                )
            })?;

        let execution_target = SessionExecutionTarget {
            kind: SessionExecutionTargetKind::ManagedWorktree,
            worktree_id: Some(worktree.worktree_id.clone()),
            root_path: worktree.path.clone(),
            base_ref,
            base_commit: Some(base_commit),
            branch: created_branch,
            lifecycle: Some(WorktreeLifecycle::Managed),
        };

        events.emit(
            "worktree://changed",
            serde_json::json!({ "projectWorkspacePath": repo_root }),
        );

        Ok(WorktreeCreateResult {
            worktree,
            execution_target,
            created: true,
        })
    }


}

// ---------------------------------------------------------------------------
// Command Registration
// ---------------------------------------------------------------------------

/// Registers all AI Tools & Developer Workflow commands onto `router`:
/// - Model Pool (9 commands)
/// - Diff & Patch (3 commands)
/// - Snapshots (26 commands)
/// - Managed Git Worktrees (10 commands; excludes `git_*_worktree*` owned by `git.rs`)
/// - Token Usage (4 commands)
pub fn register_ai_tools_commands(router: &mut DaemonRouter, store: Arc<AiToolsStore>) {
    register_model_pool_commands(router, Arc::clone(&store));
    register_diff_commands(router);
    register_snapshot_commands(router, Arc::clone(&store));
    register_worktree_commands(router, Arc::clone(&store));
    register_token_usage_commands(router, store);
}

fn register_model_pool_commands(router: &mut DaemonRouter, store: Arc<AiToolsStore>) {
    {
        let store = Arc::clone(&store);
        router.register("get_model_pools", move |_params, _events| {
            let store = Arc::clone(&store);
            async move {
                let doc = store.get_model_pools().await?;
                serialize_json(doc, "model pool document")
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("get_model_pool", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let pool_id = get_non_empty_str(req, &["poolId", "pool_id", "id"])
                    .ok_or_else(|| "Missing 'poolId' parameter".to_string())?;
                let pool = store.get_model_pool(pool_id).await?;
                serialize_json(pool, "model pool definition")
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("save_model_pool", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let pool_val = req.get("pool").cloned().unwrap_or_else(|| req.clone());
                let pool: ModelPoolDefinition = serde_json::from_value(pool_val)
                    .map_err(|err| format!("Invalid model pool definition: {err}"))?;
                let doc = store.save_model_pool(pool, &events).await?;
                serialize_json(doc, "model pool document")
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("delete_model_pool", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let pool_id = get_non_empty_str(req, &["poolId", "pool_id", "id"])
                    .ok_or_else(|| "Missing 'poolId' parameter".to_string())?;
                let doc = store.delete_model_pool(pool_id, &events).await?;
                serialize_json(doc, "model pool document")
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("set_default_model_pool", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let selection = if let Some(sel_val) = req.get("selection") {
                    serde_json::from_value::<ModelSelection>(sel_val.clone())
                        .map_err(|err| format!("Invalid model selection: {err}"))?
                } else if let Some(pool_id) = get_non_empty_str(req, &["poolId", "pool_id"]) {
                    ModelSelection::Pool {
                        pool_id: pool_id.to_string(),
                    }
                } else if let Some(model_ref) =
                    get_non_empty_str(req, &["modelRef", "model_ref", "modelId", "model_id"])
                {
                    ModelSelection::Model {
                        model_ref: model_ref.to_string(),
                    }
                } else {
                    return Err("Missing 'selection', 'poolId', or 'modelRef' parameter".to_string());
                };
                let saved = store.set_default_model_selection(selection, &events).await?;
                serialize_json(saved, "default model selection")
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("get_model_pool_status", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let pool_id = get_non_empty_str(req, &["poolId", "pool_id", "id"])
                    .ok_or_else(|| "Missing 'poolId' parameter".to_string())?;
                let statuses = store.get_model_pool_status(pool_id).await?;
                serialize_json(statuses, "model pool status")
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("retry_model_pool_member", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let model_id = get_non_empty_str(req, &["modelId", "model_id"])
                    .ok_or_else(|| "Missing 'modelId' parameter".to_string())?;
                store.retry_model_pool_member(model_id, &events).await?;
                Ok(Value::Null)
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("get_session_model_target", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?;
                let target = store
                    .get_session_model_target(
                        crate::sessions::SessionScope::from_value(req),
                        session_id,
                    )
                    .await?;
                serialize_json(target, "session model target")
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("update_session_model_target", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?;
                let selection_val = req
                    .get("selection")
                    .cloned()
                    .ok_or_else(|| "selection is required".to_string())?;
                let selection: ModelSelection = serde_json::from_value(selection_val)
                    .map_err(|err| format!("Invalid selection: {err}"))?;
                let reasoning_preset =
                    get_non_empty_str(req, &["reasoningPreset", "reasoning_preset"])
                        .map(str::to_string);
                let target = store
                    .update_session_model_target(
                        crate::sessions::SessionScope::from_value(req),
                        session_id,
                        selection,
                        reasoning_preset,
                        &events,
                    )
                    .await?;
                serialize_json(target, "session model target")
            }
        });
    }
}

fn register_diff_commands(router: &mut DaemonRouter) {
    router.register("compute_diff", |params, _events| async move {
        let req = unwrap_request(&params);
        let old_content = if let Some(text) = get_str(req, &["oldContent", "old_content"]) {
            text.to_string()
        } else if let Some(path) = get_non_empty_str(req, &["oldPath", "old_path"]) {
            fs::read_to_string(path)
                .map_err(|err| format!("Failed to read old file '{path}': {err}"))?
        } else {
            return Err("Missing 'oldContent' or 'oldPath' parameter".to_string());
        };

        let new_content = if let Some(text) = get_str(req, &["newContent", "new_content"]) {
            text.to_string()
        } else if let Some(path) = get_non_empty_str(req, &["newPath", "new_path"]) {
            fs::read_to_string(path)
                .map_err(|err| format!("Failed to read new file '{path}': {err}"))?
        } else {
            return Err("Missing 'newContent' or 'newPath' parameter".to_string());
        };

        let options: DiffOptions = req
            .get("options")
            .cloned()
            .and_then(|v| serde_json::from_value(v).ok())
            .unwrap_or_default();

        let result = compute_line_diff(&old_content, &new_content, &options);
        serialize_json(result, "diff result")
    });

    router.register("apply_patch", |params, _events| async move {
        let req = unwrap_request(&params);
        let content = get_str(req, &["content"])
            .ok_or_else(|| "Missing 'content' parameter".to_string())?;
        let patch =
            get_str(req, &["patch"]).ok_or_else(|| "Missing 'patch' parameter".to_string())?;
        let reverse = get_bool(req, &["reverse", "revert"]).unwrap_or(false);
        let patched = apply_unified_patch(content, patch, reverse)?;
        Ok(Value::String(patched))
    });

    router.register("save_merged_diff_content", |params, events| async move {
        let req = unwrap_request(&params);
        let file_path = get_non_empty_str(req, &["filePath", "file_path"])
            .ok_or_else(|| "Missing 'filePath' parameter".to_string())?;
        let content = get_str(req, &["content"])
            .ok_or_else(|| "Missing 'content' parameter".to_string())?;
        atomic_write_bytes(Path::new(file_path), content.as_bytes())?;
        events.emit(
            "diff://saved",
            serde_json::json!({ "filePath": file_path }),
        );
        Ok(Value::Null)
    });
}

// Targeted rollback is a mutation of persistent history, not a snapshot-index lookup.
mod targeted_rollback {
    use super::*;
    use crate::config::FlintStorageRoots;
    use crate::sessions::{
        DialogTurnData, DialogTurnKind, SessionMetadata, SessionStore, TurnStatus,
    };
    use openbitfun_core::service::session::SessionWriteLock;
    use serde_json::json;
    use std::io;
    use std::sync::{OnceLock, Weak};

    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Request {
        #[serde(alias = "session_id")]
        session_id: String,
        #[serde(alias = "target_turn_id")]
        target_turn_id: String,
        #[serde(
            default,
            alias = "expected_storage_turn_index",
            alias = "storageIndex",
            alias = "turnIndex",
            alias = "turn_index"
        )]
        expected_storage_turn_index: Option<usize>,
        #[serde(default, alias = "expected_catalog_revision", alias = "revision")]
        expected_catalog_revision: Option<String>,
    }

    fn read(path: &Path) -> Result<Vec<u8>, String> {
        let meta = fs::symlink_metadata(path)
            .map_err(|e| format!("Cannot read '{}': {e}", path.display()))?;
        if !meta.is_file() {
            return Err(format!("Not a regular file: '{}'", path.display()));
        }
        fs::read(path).map_err(|e| format!("Cannot read '{}': {e}", path.display()))
    }

    fn exists(path: &Path) -> Result<bool, String> {
        match fs::symlink_metadata(path) {
            Ok(m) if m.file_type().is_symlink() => {
                Err(format!("Refusing linked rollback path: {}", path.display()))
            }
            Ok(_) => Ok(true),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(e) => Err(format!("Cannot inspect '{}': {e}", path.display())),
        }
    }

    fn read_json<T: serde::de::DeserializeOwned>(path: &Path) -> Result<T, String> {
        serde_json::from_slice(&read(path)?)
            .map_err(|e| format!("Invalid persisted data '{}': {e}", path.display()))
    }

    fn indexed_file(path: &Path, prefixes: &[&str]) -> Option<usize> {
        let name = path.file_name()?.to_str()?.strip_suffix(".json")?;
        prefixes
            .iter()
            .find_map(|p| name.strip_prefix(p))?
            .parse()
            .ok()
    }

    fn indexed_files(dir: &Path, prefixes: &[&str]) -> Result<Vec<(usize, PathBuf)>, String> {
        let mut rows = Vec::new();
        if exists(dir)? {
            for entry in fs::read_dir(dir).map_err(|e| e.to_string())? {
                let entry = entry.map_err(|e| e.to_string())?;
                if let Some(i) = indexed_file(&entry.path(), prefixes) {
                    if !entry.file_type().map_err(|e| e.to_string())?.is_file() {
                        return Err(format!(
                            "Not a regular history file: {}",
                            entry.path().display()
                        ));
                    }
                    rows.push((i, entry.path()));
                }
            }
        }
        rows.sort_by_key(|r| r.0);
        Ok(rows)
    }

    struct History {
        turns: Vec<(PathBuf, DialogTurnData)>,
        target: usize, // ordinal in the sorted disk rows; never a storage index
    }

    impl History {
        fn load(dir: &Path, req: &Request) -> Result<Self, String> {
            if !fs::symlink_metadata(dir).is_ok_and(|m| m.is_dir()) {
                return Err("Session storage is not a regular directory".into());
            }
            if exists(&dir.join("session-revert.json"))? {
                return Err("A session revert is already staged or requires recovery".into());
            }
            let mut turns = Vec::new();
            let mut ids = HashSet::new();
            let mut last = None;
            let mut target = None;
            for (i, path) in indexed_files(&dir.join("turns"), &["turn-", "turn_"])? {
                let raw: Value = read_json(&path)?;
                // The read DTO supplies a default index for display compatibility.
                // A destructive operation cannot use that default as evidence.
                if get_usize(&raw, &["turnIndex", "turn_index"]) != Some(i) {
                    return Err(format!(
                        "Invalid persisted turn index in '{}'",
                        path.display()
                    ));
                }
                let turn: DialogTurnData =
                    serde_json::from_value(raw).map_err(|e| e.to_string())?;
                if turn.session_id != req.session_id
                    || turn.turn_id.trim().is_empty()
                    || last == Some(i)
                    || !ids.insert(turn.turn_id.clone())
                {
                    return Err(format!(
                        "Ambiguous persisted turn identity in '{}'",
                        path.display()
                    ));
                }
                if turn.status == TurnStatus::InProgress {
                    return Err("Session rollback requires settled turns".into());
                }
                if turn.turn_id == req.target_turn_id {
                    target = Some(turns.len());
                }
                last = Some(i);
                turns.push((path, turn));
            }
            let target = target.ok_or_else(|| {
                format!(
                    "Turn '{}' not found in persisted session '{}'",
                    req.target_turn_id, req.session_id
                )
            })?;
            if req
                .expected_storage_turn_index
                .is_some_and(|i| i != turns[target].1.turn_index)
            {
                return Err("Rollback target storage index is stale".into());
            }
            Ok(Self { turns, target })
        }

        fn boundary(&self) -> usize {
            self.turns[self.target].1.turn_index
        }

        fn validate_catalog(&self, req: &Request, catalog: &Value) -> Result<(), String> {
            if req
                .expected_catalog_revision
                .as_deref()
                .is_some_and(|rev| catalog["revision"] != rev)
            {
                return Err("Rollback target catalog revision is stale".into());
            }
            let rows = catalog["entries"]
                .as_array()
                .ok_or("Invalid session catalog")?;
            let mut ids = HashSet::new();
            let mut slots = HashSet::new();
            for row in rows {
                let id = row["turnId"]
                    .as_str()
                    .ok_or("Missing catalog turn identity")?;
                let idx =
                    get_usize(row, &["storageTurnIndex"]).ok_or("Missing catalog turn index")?;
                if !ids.insert(id) || !slots.insert(idx) {
                    return Err("Ambiguous session catalog boundary".into());
                }
            }
            if !rows.iter().any(|r| {
                r["turnId"] == req.target_turn_id && r["storageTurnIndex"] == self.boundary()
            }) {
                return Err("Target turn is not in the current session catalog".into());
            }
            Ok(())
        }

        fn metadata_after(&self, mut meta: SessionMetadata) -> SessionMetadata {
            let kept = &self.turns[..self.target];
            meta.turn_count = kept.len();
            meta.message_count = kept
                .iter()
                .map(|(_, t)| {
                    1 + t
                        .model_rounds
                        .iter()
                        .map(|r| r.text_items.len())
                        .sum::<usize>()
                })
                .sum();
            meta.tool_call_count = kept
                .iter()
                .flat_map(|(_, t)| &t.model_rounds)
                .map(|r| r.tool_items.len())
                .sum();
            let user_turns = kept
                .iter()
                .map(|(_, t)| t)
                .filter(|t| t.kind == DialogTurnKind::UserDialog);
            meta.last_finished_at = user_turns.clone().filter_map(|t| t.end_time).max();
            let last = user_turns.last();
            meta.last_turn = last.map(|t| crate::sessions::SessionLastTurn {
                turn_id: t.turn_id.clone(),
                turn_index: t.turn_index,
                status: t.status,
                end_time: t.end_time,
                execution_generation: None,
                recovery_pending: None,
            });
            meta.last_user_dialog_agent_type = last.and_then(|t| t.agent_type.clone());
            if meta
                .current_context_usage
                .as_ref()
                .is_some_and(|u| !kept.iter().any(|(_, t)| u["turnId"] == t.turn_id))
            {
                meta.current_context_usage = None;
            }
            meta.unread_completion = None;
            meta.needs_user_attention = None;
            meta.last_active_at = now_unix_millis().max(meta.last_active_at);
            meta
        }
    }

    // Keep immutable images as handles until the journal needs their bytes. A long
    // session may touch many binary files; never materialize the whole suffix.
    #[derive(Debug, PartialEq, Eq)]
    enum Image {
        Missing,
        Snapshot(PathBuf),
        Git { oid: String, mode: u32 },
        Json { expected: Vec<u8>, updated: Vec<u8> },
    }

    type Changes = Vec<(PathBuf, Image)>;

    fn git_bytes(workspace: &Path, args: &[&str]) -> Result<Vec<u8>, String> {
        let out = openbitfun_core::util::process_manager::create_command("git")
            .current_dir(workspace)
            .args(["--no-optional-locks", "--no-replace-objects"])
            .args(args)
            .env_remove("GIT_DIR")
            .env_remove("GIT_WORK_TREE")
            .env("GIT_NO_LAZY_FETCH", "1")
            .env("GIT_TERMINAL_PROMPT", "0")
            .output()
            .map_err(|e| format!("Cannot read Git checkpoint: {e}"))?;
        if !out.status.success() {
            return Err(format!(
                "Cannot read Git checkpoint: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            ));
        }
        Ok(out.stdout)
    }

    impl Image {
        fn read(&self, workspace: &Path) -> Result<Option<Vec<u8>>, String> {
            match self {
                Self::Missing => Ok(None),
                Self::Snapshot(path) => read(path).map(Some),
                Self::Git { oid, .. } => git_bytes(workspace, &["cat-file", "blob", oid]).map(Some),
                Self::Json { updated, .. } => Ok(Some(updated.clone())),
            }
        }

        fn matches_file(&self, path: &Path, workspace: &Path) -> Result<bool, String> {
            let contents = match fs::symlink_metadata(path) {
                Ok(m) if m.is_file() => {
                    #[cfg(unix)]
                    if let Self::Git { mode, .. } = self {
                        use std::os::unix::fs::PermissionsExt;
                        if (m.permissions().mode() & 0o111 != 0) != (*mode == 0o755) {
                            return Ok(false);
                        }
                    }
                    Some(read(path)?)
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => None,
                _ => return Err(format!("Not a regular rollback file: {}", path.display())),
            };
            Ok(contents == self.read(workspace)?)
        }

        fn git(oid: &str, mode: &str) -> Result<Self, String> {
            if !is_git_oid(oid) {
                return Err("Invalid Git checkpoint object ID".into());
            }
            match mode {
                "000000" if oid.bytes().all(|b| b == b'0') => Ok(Self::Missing),
                "100644" | "100755" => Ok(Self::Git {
                    oid: oid.to_owned(),
                    mode: if mode == "100755" { 0o755 } else { 0o644 },
                }),
                _ => Err(format!("Unsupported file mode in Git checkpoint: {mode}")),
            }
        }
    }

    fn is_git_oid(id: &str) -> bool {
        matches!(id.len(), 40 | 64) && id.bytes().all(|b| b.is_ascii_hexdigit())
    }

    struct FileDelta {
        before: Image,
        after: Image,
    }

    // Group by real path and persisted storage boundary, not by the order that
    // the two snapshot producers happen to be read. A native before/after pair
    // brackets the whole turn, including legacy per-operation snapshots.
    type FilePlan = BTreeMap<PathBuf, (String, BTreeMap<usize, FileDelta>)>;

    fn plan_workspace(
        files: FilePlan,
        workspace: &Path,
        changes: &mut Changes,
        heads: &mut BTreeMap<PathBuf, Image>,
    ) -> Result<Vec<String>, String> {
        let mut restored = Vec::new();
        for (path, (name, turns)) in files {
            let mut deltas = turns.into_values();
            let FileDelta { before, mut after } =
                deltas.next().ok_or("Empty file rollback plan")?;
            for next in deltas {
                let mode_conflict = matches!((&after, &next.before),
                    (Image::Git {mode: a, ..}, Image::Git {mode: b, ..}) if a != b);
                if mode_conflict
                    || (after != next.before
                        && after.read(workspace)? != next.before.read(workspace)?)
                {
                    return Err(format!("File '{name}' changed between captured turns"));
                }
                after = next.after;
            }
            // A legacy preview can already be at its before-image. Do not
            // rewrite it or a user's later edit to the same path.
            if before.matches_file(&path, workspace)? {
                continue;
            }
            if !after.matches_file(&path, workspace)? {
                return Err(format!("File '{name}' changed since its recorded snapshot"));
            }
            heads.insert(path.clone(), after);
            changes.push((path, before));
            restored.push(name);
        }
        Ok(restored)
    }

    // Reject linked parents (even dangling ones) and Git's administrative state.
    fn workspace_file(root: &Path, name: &str) -> Result<PathBuf, String> {
        use std::path::Component;
        let name = Path::new(name);
        let relative = if name.is_absolute() {
            dunce::simplified(name)
                .strip_prefix(dunce::simplified(root))
                .map_err(|_| format!("Snapshot path outside workspace: {}", name.display()))?
        } else {
            name
        };
        let mut path = root.to_owned();
        for part in relative.components() {
            match part {
                Component::CurDir => continue,
                Component::Normal(p) if !p.eq_ignore_ascii_case(".git") => path.push(p),
                _ => return Err(format!("Unsafe snapshot path: {}", name.display())),
            }
            match fs::symlink_metadata(&path) {
                Ok(m) if m.file_type().is_symlink() => {
                    return Err(format!("Linked snapshot path: {}", path.display()))
                }
                Ok(_) => {
                    path = fs::canonicalize(&path).map_err(|e| e.to_string())?;
                    if !path.starts_with(root) {
                        return Err(format!(
                            "Snapshot path escapes workspace: {}",
                            name.display()
                        ));
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => (),
                Err(e) => return Err(format!("Cannot inspect '{}': {e}", path.display())),
            }
        }
        if path == root {
            return Err("Snapshot path names the workspace itself".into());
        }
        Ok(path)
    }

    fn snapshot_changes(
        store: &AiToolsStore,
        scope: &SnapshotScope,
        sid: &str,
        history: &History,
        files: &mut FilePlan,
        changes: &mut Changes,
    ) -> Result<(), String> {
        let path = store.snapshot_index_path(&scope.workspace_key);
        if !exists(&path)? {
            return Ok(());
        }
        let expected = read(&path)?;
        let mut index: WorkspaceSnapshotIndex =
            serde_json::from_slice(&expected).map_err(|e| e.to_string())?;
        let Some(session) = index.sessions.get_mut(sid) else {
            return Ok(());
        };
        let boundary = history.boundary();
        let mut turns = BTreeMap::new();
        for op in session
            .operations
            .iter()
            .filter(|op| op.turn_index >= boundary)
        {
            if op.session_id != sid
                || history
                    .turns
                    .binary_search_by_key(&op.turn_index, |(_, t)| t.turn_index)
                    .is_err()
            {
                return Err("Snapshot operation has no matching persisted session turn".into());
            }
            let (first, last) = turns
                .entry((&op.file_path, op.turn_index))
                .or_insert((op, op));
            if op.seq_in_turn < first.seq_in_turn {
                *first = op;
            }
            if op.seq_in_turn > last.seq_in_turn {
                *last = op;
            }
        }
        if turns.is_empty() {
            return Ok(());
        }
        if index.workspace_id != scope.workspace_id
            || !paths_equal(&index.workspace_path, &scope.workspace_path)
            || session.session_id != sid
        {
            return Err("Snapshot index does not match the session workspace".into());
        }
        let root = fs::canonicalize(&scope.workspace_path)
            .map_err(|e| format!("Cannot resolve workspace: {e}"))?;
        let image = |exists: bool, id: Option<&str>| -> Result<Image, String> {
            if !exists {
                return Ok(Image::Missing);
            }
            let id = id.ok_or("Missing file image in snapshot index")?;
            if Path::new(id).file_name().and_then(|s| s.to_str()) != Some(id) {
                return Err("Invalid snapshot blob identity".into());
            }
            Ok(Image::Snapshot(
                store
                    .snapshot_blobs_dir(&scope.workspace_key)
                    .join(format!("{id}.dat")),
            ))
        };
        for ((name, idx), (first, last)) in turns {
            let path = workspace_file(&root, name)?;
            let delta = FileDelta {
                before: image(first.before_existed, first.before_blob_id.as_deref())?,
                after: image(last.after_existed, last.after_blob_id.as_deref())?,
            };
            if files
                .entry(path)
                .or_insert_with(|| (name.clone(), BTreeMap::new()))
                .1
                .insert(idx, delta)
                .is_some()
            {
                return Err(format!(
                    "Ambiguous snapshot records for '{name}' in turn {idx}"
                ));
            }
        }
        session.operations.retain(|op| op.turn_index < boundary);
        session.updated_at_ms = now_unix_millis();
        changes.push((
            path,
            Image::Json {
                expected,
                updated: serde_json::to_vec(&index).map_err(|e| e.to_string())?,
            },
        ));
        Ok(())
    }

    // Diff *immutable checkpoint trees*, not HEAD, the index or today's worktree.
    // In particular, a new unrelated untracked file is never a rollback candidate.
    fn add_git_delta(
        root: &Path,
        turn: usize,
        before: &str,
        after: &str,
        files: &mut FilePlan,
    ) -> Result<(), String> {
        if !is_git_oid(before) || !is_git_oid(after) {
            return Err("Invalid checkpoint commit ID".into());
        }
        let raw = git_bytes(
            root,
            &[
                "diff-tree",
                "-r",
                "--raw",
                "-z",
                "--no-abbrev",
                "--no-renames",
                "--no-commit-id",
                "--no-ext-diff",
                "--ignore-submodules=none",
                before,
                after,
                "--",
            ],
        )?;
        if raw.is_empty() {
            return Ok(());
        }
        // -z pairs an ASCII raw header with one unquoted path; renames are a
        // deletion and an addition, so spaces, tabs and newlines aren't delimiters.
        let fields = std::str::from_utf8(&raw)
            .map_err(|_| "Unrepresentable Git checkpoint path")?
            .strip_suffix('\0')
            .ok_or("Incomplete checkpoint diff")?;
        let mut fields = fields.split('\0');
        while let Some(header) = fields.next() {
            let name = fields.next().ok_or("Missing checkpoint path")?;
            let parts: Vec<_> = header
                .strip_prefix(':')
                .ok_or("Invalid checkpoint diff")?
                .split(' ')
                .collect();
            let [mode_before, mode_after, old, new, _] = parts.as_slice() else {
                return Err("Invalid checkpoint delta".into());
            };
            let path = workspace_file(root, name)?;
            files
                .entry(path)
                .or_insert_with(|| (name.to_owned(), BTreeMap::new()))
                .1
                .insert(
                    turn,
                    FileDelta {
                        before: Image::git(old, mode_before)?,
                        after: Image::git(new, mode_after)?,
                    },
                );
        }
        Ok(())
    }

    fn native_changes(
        store: &AiToolsStore,
        sid: &str,
        ws_id: Option<&str>,
        ws_path: Option<&str>,
        history: &History,
        retired: &BTreeMap<String, usize>,
        mut required: BTreeSet<(String, String)>,
        files: &mut FilePlan,
        changes: &mut Changes,
    ) -> Result<(), String> {
        use openbitfun_core::flint_checkpoint::{
            CheckpointIndex, CheckpointStore, TurnCheckpointRecord, TurnWorkspaceCheckpointQuality,
            CHECKPOINT_SCHEMA_VERSION,
        };
        let checkpoints = CheckpointStore::new(store.base_dir.join("turn_checkpoints"));
        let dir = checkpoints.session_dir(sid).map_err(|e| e.to_string())?;
        let path = dir.join("session-workspace-checkpoints.json");
        if !exists(&path)? {
            return if required.is_empty() {
                Ok(())
            } else {
                Err("Missing kernel turn checkpoint index".into())
            };
        }
        // A read-only preflight must not quarantine or repair an unreadable index.
        let expected = read(&path)?;
        let mut doc: Value = serde_json::from_slice(&expected).map_err(|e| e.to_string())?;
        let index = CheckpointIndex::deserialize(&doc).map_err(|e| e.to_string())?;
        if index.schema_version != CHECKPOINT_SCHEMA_VERSION || index.session_id != sid {
            return Err("Invalid kernel turn checkpoint index".into());
        }
        let mut pairs = BTreeMap::<usize, [Option<&TurnCheckpointRecord>; 2]>::new();
        for rec in &index.checkpoints {
            if rec.session_id != sid {
                return Err("Kernel checkpoint session mismatch".into());
            }
            let Some(&idx) = retired.get(&rec.turn_id) else {
                if rec.turn_index as usize >= history.boundary() {
                    return Err(format!(
                        "No matching session turn for checkpoint '{}'",
                        rec.checkpoint_id
                    ));
                }
                continue;
            };
            if idx != rec.turn_index as usize
                || rec.schema_version != CHECKPOINT_SCHEMA_VERSION
                || ws_id.is_some_and(|id| rec.workspace_id != id)
                || !ws_path.is_some_and(|p| {
                    paths_equal(p, &rec.workspace_path)
                        && paths_equal(p, &rec.snapshot.workspace_path)
                })
            {
                return Err(format!(
                    "Kernel checkpoint '{}' does not match the session boundary",
                    rec.checkpoint_id
                ));
            }
            let slot = usize::from(!rec.boundary.is_before());
            if pairs.entry(idx).or_default()[slot].replace(rec).is_some() {
                return Err(format!("Duplicate kernel checkpoint for {}", rec.turn_id));
            }
            required.remove(&(rec.turn_id.clone(), rec.checkpoint_id.clone()));
        }
        if !required.is_empty() {
            return Err("Missing recorded kernel checkpoint for retired turn".into());
        }
        if pairs.is_empty() {
            return Ok(());
        }

        for (idx, pair) in pairs {
            let [Some(before), Some(after)] = pair else {
                return Err(format!("Incomplete kernel checkpoint pair for turn {idx}"));
            };
            // Non-Git kernels record conversation-only markers even for text-only
            // turns. They cannot witness a tool's changes to the filesystem.
            if pair
                .iter()
                .flatten()
                .all(|r| r.quality == TurnWorkspaceCheckpointQuality::Unavailable)
                && history.turns.iter().any(|(_, t)| {
                    t.turn_id == before.turn_id
                        && t.model_rounds.iter().all(|r| r.tool_items.is_empty())
                })
            {
                continue;
            }
            let commit = |r: &'_ TurnCheckpointRecord| -> Result<String, String> {
                if r.quality != TurnWorkspaceCheckpointQuality::Exact
                    || r.quality != r.snapshot.quality
                    || !r.snapshot.omissions.is_empty()
                    || r.checkpoint_commit != r.snapshot.checkpoint_commit
                {
                    return Err(format!(
                        "Cannot restore incomplete kernel checkpoint '{}'",
                        r.checkpoint_id
                    ));
                }
                r.snapshot
                    .checkpoint_commit
                    .clone()
                    .ok_or_else(|| format!("Missing Git commit for '{}'", r.checkpoint_id))
            };
            let root = fs::canonicalize(&before.workspace_path).map_err(|e| e.to_string())?;
            if !root.join(".git").try_exists().map_err(|e| e.to_string())? {
                return Err("Checkpoint workspace is no longer a repository root".into());
            }
            add_git_delta(&root, idx, &commit(before)?, &commit(after)?, files)?;
        }
        // Stage the same index truncation as CheckpointStore, alongside both
        // history and workspace files. Preserve the kept records byte-for-value,
        // Git objects/refs and pre-existing rewind safety copies.
        doc["checkpoints"]
            .as_array_mut()
            .ok_or("Invalid checkpoint records")?
            .retain(|r| {
                !r["turnId"]
                    .as_str()
                    .is_some_and(|id| retired.contains_key(id))
            });
        changes.push((
            path,
            Image::Json {
                expected,
                updated: serde_json::to_vec(&doc).map_err(|e| e.to_string())?,
            },
        ));
        Ok(())
    }

    // A workspace and its session can be on different volumes. Keep the old
    // inode beside each destination (rename, never a cross-device move). A
    // small write-ahead manifest makes the inverse idempotent after a crash.
    #[derive(Serialize, Deserialize)]
    struct Journal {
        id: Uuid,
        session_dir: PathBuf,
        session_id: String,
        files: Vec<(PathBuf, bool)>,
        // Native history is append-only. Moving its live leaf is the last
        // step, and is itself a durable commit record if the reply is lost.
        kernel_commit_leaf: Option<String>,
    }

    fn remove_if_present(path: &Path) -> Result<(), String> {
        match fs::remove_file(path) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(format!("Cannot remove '{}': {e}", path.display())),
        }
    }

    impl Journal {
        fn prepare(
            dir: &Path,
            req: &Request,
            changes: &Changes,
            leaf: Option<String>,
        ) -> Result<Self, String> {
            let mut files = Vec::new();
            let mut seen = HashSet::new();
            for (path, _) in changes {
                if !seen.insert(path) {
                    return Err(format!(
                        "Conflicting rollback records for '{}'",
                        path.display()
                    ));
                }
                let existed = match fs::symlink_metadata(path) {
                    Ok(m) if m.is_file() => true,
                    Err(e) if e.kind() == io::ErrorKind::NotFound => false,
                    Ok(_) => {
                        return Err(format!("Not a regular rollback file: '{}'", path.display()))
                    }
                    Err(e) => return Err(format!("Cannot inspect '{}': {e}", path.display())),
                };
                files.push((path.clone(), existed));
            }
            Ok(Self {
                id: Uuid::new_v4(),
                session_dir: dir.to_owned(),
                session_id: req.session_id.clone(),
                files,
                kernel_commit_leaf: leaf,
            })
        }

        fn path(&self, store: &AiToolsStore) -> PathBuf {
            store
                .base_dir
                .join("rollback-transactions")
                .join(format!("{}.pending", self.id))
        }

        fn backup(&self, i: usize) -> PathBuf {
            self.files[i]
                .0
                .with_file_name(format!(".flint-rollback-{}-{i}", self.id))
        }

        fn apply(
            &self,
            changes: Changes,
            workspace: &Path,
            heads: &BTreeMap<PathBuf, Image>,
        ) -> Result<(), String> {
            for (i, (path, image)) in changes.into_iter().enumerate() {
                let replacement = image.read(workspace)?;
                let backup = self.backup(i);
                if self.files[i].1 {
                    fs::rename(&path, &backup)
                        .map_err(|e| format!("Cannot stage '{}': {e}", path.display()))?;
                    // A checkpoint capture or metadata save can have a separate
                    // writer. Compare the bytes we actually claimed, not a cached mtime.
                    if let Image::Json { expected, .. } = &image {
                        if read(&backup)? != *expected {
                            return Err(format!(
                                "Stored state changed during rollback: {}",
                                path.display()
                            ));
                        }
                    }
                    if let Some(head) = heads.get(&path) {
                        if !head.matches_file(&backup, workspace)? {
                            return Err(format!(
                                "File changed during rollback: {}",
                                path.display()
                            ));
                        }
                    }
                } else if exists(&path)?
                    || matches!(image, Image::Json { .. })
                    || heads.get(&path).is_some_and(|head| *head != Image::Missing)
                {
                    return Err(format!("File changed during rollback: {}", path.display()));
                } else if replacement.is_some() {
                    fs::create_dir_all(path.parent().ok_or("Missing file parent")?)
                        .map_err(|e| e.to_string())?;
                    // Witness that this transaction reached this absent path;
                    // recovery must not delete files for steps never started.
                    fs::File::create_new(&backup).map_err(|e| e.to_string())?;
                }
                if let Some(bytes) = replacement {
                    atomic_write_bytes(&path, &bytes)?;
                    #[cfg(unix)]
                    {
                        use std::os::unix::fs::PermissionsExt;
                        let source = if self.files[i].1 { &backup } else { &path };
                        let mut permissions = fs::metadata(source)
                            .map_err(|e| e.to_string())?
                            .permissions();
                        if let Image::Git { mode, .. } = image {
                            let base = permissions.mode() & 0o777;
                            let exec = if mode == 0o755 {
                                (base & 0o444) >> 2
                            } else {
                                0
                            };
                            permissions.set_mode((base & !0o111) | exec);
                        }
                        fs::set_permissions(&path, permissions).map_err(|e| e.to_string())?;
                    }
                }
            }
            Ok(())
        }

        fn undo(&self) -> Result<(), String> {
            for (i, (path, existed)) in self.files.iter().enumerate().rev() {
                let backup = self.backup(i);
                if exists(&backup)? {
                    if *existed {
                        fs::rename(&backup, path)
                            .map_err(|e| format!("Cannot restore '{}': {e}", path.display()))?;
                    } else {
                        remove_if_present(path)?;
                        remove_if_present(&backup)?;
                    }
                }
            }
            Ok(())
        }

        fn cleanup(&self) -> Result<(), String> {
            for i in 0..self.files.len() {
                remove_if_present(&self.backup(i))?;
            }
            Ok(())
        }

        fn invalidate_list_cache(&self) -> Result<(), String> {
            // index.json is derived from all sessions' metadata. Never restore
            // a saved copy of a shared index over another session's update.
            remove_if_present(
                &self
                    .session_dir
                    .parent()
                    .ok_or("Missing session storage root")?
                    .join("index.json"),
            )
        }
    }

    fn kernel_tree(store: &AiToolsStore, sid: &str) -> PathBuf {
        store
            .base_dir
            .join("kernel_sessions")
            .join(sid)
            .join("session.jsonl")
    }

    fn journals(store: &AiToolsStore) -> Result<Vec<(PathBuf, Journal)>, String> {
        let root = store.base_dir.join("rollback-transactions");
        let mut journals = Vec::new();
        if !exists(&root)? {
            return Ok(journals);
        }
        for entry in fs::read_dir(root).map_err(|e| e.to_string())? {
            let path = entry.map_err(|e| e.to_string())?.path();
            let extension = path.extension().and_then(|e| e.to_str());
            if !matches!(extension, Some("pending" | "done")) {
                continue;
            }
            let journal: Journal = read_json(&path)?;
            crate::sessions::validate_session_id(&journal.session_id)?;
            if path.file_stem().and_then(|p| p.to_str()) != Some(&journal.id.to_string())
                || journal.session_dir.file_name().and_then(|p| p.to_str())
                    != Some(journal.session_id.as_str())
                || !fs::symlink_metadata(&journal.session_dir).is_ok_and(|m| m.is_dir())
            {
                return Err(format!("Invalid rollback journal '{}'", path.display()));
            }
            journals.push((path, journal));
        }
        Ok(journals)
    }

    fn recover(store: &AiToolsStore) -> Result<(), String> {
        for (path, journal) in journals(store)? {
            let extension = path.extension().and_then(|e| e.to_str());
            let bucket = journal
                .session_dir
                .parent()
                .ok_or("Missing recovery storage root")?;
            let _guard = SessionWriteLock::try_acquire_for_maintenance(bucket, &journal.session_id)
                .map_err(|e| format!("Cannot recover session '{}': {e}", journal.session_id))?;
            let committed = extension == Some("done")
                || match journal.kernel_commit_leaf.as_deref() {
                    None => false,
                    Some(leaf) => {
                        flint_kernel::SessionTree::load_history_index(kernel_tree(
                            store,
                            &journal.session_id,
                        ))
                        .map_err(|e| e.to_string())?
                        .active_leaf_id()
                            == Some(leaf)
                    }
                };
            if committed {
                journal.invalidate_list_cache()?;
                journal.cleanup()?;
            } else {
                journal.undo()?;
                journal.invalidate_list_cache()?;
            }
            remove_if_present(&path)?;
        }
        Ok(())
    }

    // Resolve through the persistence owner (worktrees, legacy buckets and
    // product-home overrides), not relative to the caller's workspace path.
    async fn resolve(
        store: &AiToolsStore,
        raw: &Value,
        req: &Request,
    ) -> Result<(crate::sessions::SessionScope, SessionStore, PathBuf), String> {
        if get_non_empty_str(raw, &["workspaceHostname", "workspace_hostname"])
            .is_some_and(|h| !h.eq_ignore_ascii_case("localhost"))
        {
            return Err("Rollback is unavailable for remote workspaces".into());
        }
        let mut scope = crate::sessions::SessionScope::from_value(raw);
        let base = store.base_dir.clone();
        let (sessions, workspaces) = tokio::task::spawn_blocking(move || {
            let env = FlintStorageRoots::from_env();
            let roots = if env.user_root == base {
                env
            } else {
                FlintStorageRoots::from_user_root(base.clone())
            };
            let ws = Arc::new(crate::workspace::WorkspaceStore::with_roots(roots.clone()));
            let sessions = SessionStore::with_roots(roots, Some(ws.clone()));
            let _ = sessions
                .kernel_sessions_root
                .set(base.join("kernel_sessions"));
            (sessions, ws)
        })
        .await
        .map_err(|e| e.to_string())?;
        let binding = if let Some(id) = &scope.workspace_id {
            workspaces.find_workspace_any(id).await
        } else if let Some(path) = &scope.workspace_path {
            workspaces.find_workspace_by_path(path).await
        } else {
            return Err("Session workspace is required for rollback".into());
        };
        if let Some(ws) = binding {
            if ws.workspace_kind == "remote" {
                return Err("Rollback is unavailable for remote workspaces".into());
            }
            if scope
                .workspace_path
                .as_ref()
                .is_some_and(|p| !paths_equal(p, &ws.root_path))
            {
                return Err("Workspace path does not match its registered ID".into());
            }
            scope.workspace_id.get_or_insert(ws.id);
            scope.workspace_path.get_or_insert(ws.root_path);
        }
        let dir = sessions
            .resolve_storage_directory(
                scope.workspace_id.as_deref(),
                scope.workspace_path.as_deref(),
                Some(&req.session_id),
            )
            .await?;
        Ok((scope, sessions, dir))
    }

    fn rollback(
        store: &AiToolsStore,
        req: Request,
        scope: crate::sessions::SessionScope,
        dir: PathBuf,
        sessions: SessionStore,
        router: Option<Arc<DaemonRouter>>,
        events: &DaemonEventBus,
    ) -> Result<Value, String> {
        let rt = tokio::runtime::Handle::current();
        let sid = req.session_id.as_str();
        if journals(store)?
            .iter()
            .any(|(p, j)| j.session_id == sid && p.extension().is_some_and(|e| e == "pending"))
        {
            return Err(
                "A previous rollback requires recovery; reopen the daemon before retrying".into(),
            );
        }
        let tree_path = kernel_tree(store, sid);
        // Identity and index come from disk, never from a synthesized view. Do
        // the ordinary (no compaction) stale check before creating a lock file.
        // The display loader can repair abandoned turns, so it must *only* run
        // under the maintenance lock, even when called for a read-only guard.
        let has_projection = || -> Result<bool, String> {
            if !exists(&tree_path)? {
                return Ok(false);
            }
            let tree = flint_kernel::SessionTree::load_history_index(&tree_path)
                .map_err(|e| e.to_string())?;
            let projected = tree
                .entries()
                .any(|e| matches!(e.kind, flint_kernel::SessionEntryKind::Compaction { .. }));
            Ok(projected)
        };
        let raw_catalog = |history: &History| {
            Arc::new(crate::chat_ai::build_turn_catalog(
                sid,
                history.turns.iter().map(|(_, t)| t),
            ))
        };
        {
            let initial = History::load(&dir, &req)?;
            if req.expected_catalog_revision.is_some() && !has_projection()? {
                initial.validate_catalog(&req, &raw_catalog(&initial))?;
            }
        }
        let bucket = dir.parent().ok_or("Missing session storage root")?;
        let _writer = SessionWriteLock::try_acquire_for_maintenance(bucket, sid)
            .map_err(|e| format!("Cannot lock persisted session for rollback: {e}"))?;
        let history = History::load(&dir, &req)?;
        let metadata_path = dir.join("metadata.json");
        let metadata_bytes = read(&metadata_path)?;
        let metadata: SessionMetadata =
            serde_json::from_slice(&metadata_bytes).map_err(|e| e.to_string())?;
        if metadata
            .last_turn
            .as_ref()
            .is_some_and(|h| h.status == TurnStatus::InProgress)
        {
            return Err("Session rollback requires a settled history head".into());
        }
        let has_tree = exists(&tree_path)?;
        let catalog = if has_tree && has_projection()? {
            // Include headless compression receipts and exclude inactive ones,
            // using exactly the same catalog the view/window API returns.
            rt.block_on(sessions.load_indexed_window(
                scope.clone(),
                sid,
                crate::sessions::ViewRange::Tail(1),
            ))?
            .ok_or("Session catalog not found")?
            .catalog
        } else {
            raw_catalog(&history)
        };
        history.validate_catalog(&req, &catalog)?;
        let boundary = history.boundary();
        if metadata.session_id != sid
            || metadata.remote_connection_id.is_some()
            || metadata.remote_ssh_host.is_some()
            || metadata
                .workspace_hostname
                .as_deref()
                .is_some_and(|h| !h.is_empty() && !h.eq_ignore_ascii_case("localhost"))
        {
            return Err("Session is not bound to the requested local workspace".into());
        }
        if let (Some(asked), Some(owner)) = (&scope.workspace_id, &metadata.workspace_id) {
            if asked != owner {
                return Err("Session workspace ID mismatch".into());
            }
        }
        if let (Some(asked), Some(owner)) = (&scope.workspace_path, &metadata.workspace_path) {
            if !paths_equal(asked, owner) {
                return Err("Session workspace path mismatch".into());
            }
        }
        // resolve_storage_directory also supports old cross-bucket lookups by
        // Session ID. Require positive ownership, not just an ID found in a scan.
        if !scope
            .workspace_id
            .as_ref()
            .zip(metadata.workspace_id.as_ref())
            .is_some_and(|(a, b)| a == b)
            && !scope
                .workspace_path
                .as_ref()
                .zip(metadata.workspace_path.as_ref())
                .is_some_and(|(a, b)| paths_equal(a, b))
        {
            return Err("Cannot verify the workspace that owns the persisted session".into());
        }
        let ws_path = metadata
            .workspace_path
            .as_deref()
            .or(scope.workspace_path.as_deref());
        let ws_id = metadata
            .workspace_id
            .as_deref()
            .or(scope.workspace_id.as_deref());

        // Check the live host queue as well as the durable turn status. For an
        // ACP-owned upstream transcript a local truncate cannot prove a rewind.
        if crate::chat_ai::is_acp_session_metadata(sid, &metadata) {
            return Err("History rollback is unavailable for provider-owned ACP sessions".into());
        }
        if let Some(queue) = router
            .as_ref()
            .and_then(|r| r.handlers.get("manage_dialog_queue"))
        {
            let queue = rt.block_on(queue(
                json!({"request":{"sessionId":sid, "action":"list"}}),
                events.clone(),
            ))?;
            if !queue["activeTurnId"].is_null()
                || queue["items"]
                    .as_array()
                    .is_none_or(|items| !items.is_empty())
            {
                return Err("Session rollback requires an idle session with an empty queue".into());
            }
        }

        let mut changes = Vec::new();
        let mut files = FilePlan::new();
        // Older snapshot producers key by path; current ones key by workspace ID.
        let mut identities = BTreeSet::new();
        if let Some(id) = ws_id {
            identities.insert(id.to_owned());
        }
        if let Some(path) = ws_path {
            identities.insert(normalize_path_string(path));
        }
        for identity in identities {
            let scope = SnapshotScope {
                workspace_key: sanitize_path_key(&identity),
                workspace_id: identity,
                workspace_path: ws_path.unwrap_or_default().to_owned(),
            };
            snapshot_changes(store, &scope, sid, &history, &mut files, &mut changes)?;
        }

        let mut retired = Vec::new();
        let mut indices = BTreeMap::new();
        let mut catalog_ids = HashSet::new();
        for entry in catalog["entries"]
            .as_array()
            .ok_or("Invalid turn catalog")?
        {
            let idx =
                get_usize(entry, &["storageTurnIndex"]).ok_or("Missing catalog storage index")?;
            let id = entry["turnId"]
                .as_str()
                .ok_or("Missing catalog turn identity")?;
            catalog_ids.insert(id);
            if idx >= boundary {
                indices.insert(id.to_owned(), idx);
                retired.push(id.to_owned());
            }
        }
        let mut required = BTreeSet::new();
        let leaf = if has_tree {
            let tree = flint_kernel::SessionTree::load_history_index(&tree_path)
                .map_err(|e| e.to_string())?;
            let branch = tree.active_branch();
            let mut leaf = None;
            for e in branch {
                let Some(id) = e.turn_id.as_ref() else {
                    continue;
                };
                if indices.contains_key(id) {
                    if leaf.is_none() {
                        leaf = Some(
                            e.parent_id
                                .clone()
                                .ok_or("Missing preceding kernel entry")?,
                        );
                    }
                    if let flint_kernel::SessionEntryKind::CheckpointRef { checkpoint_id, .. } =
                        &e.kind
                    {
                        required.insert((id.to_owned(), checkpoint_id.clone()));
                    }
                } else if leaf.is_some() || !catalog_ids.contains(id.as_str()) {
                    return Err("Kernel branch does not match the persisted history suffix".into());
                }
            }
            leaf
        } else {
            None
        };
        let switch = router
            .as_ref()
            .and_then(|r| r.handlers.get("flint_kernel_switch_branch"));
        if leaf.is_some() && switch.is_none() {
            return Err("Kernel history owner is unavailable".into());
        }
        native_changes(
            store,
            sid,
            ws_id,
            ws_path,
            &history,
            &indices,
            required,
            &mut files,
            &mut changes,
        )?;
        let workspace = PathBuf::from(ws_path.unwrap_or_default());
        let mut file_changes = Vec::new();
        let mut heads = BTreeMap::new();
        let restored = plan_workspace(files, &workspace, &mut file_changes, &mut heads)?;
        file_changes.append(&mut changes);
        let mut changes = file_changes;

        for (path, _) in &history.turns[history.target..] {
            changes.push((path.clone(), Image::Missing));
        }
        for (idx, path) in indexed_files(&dir.join("snapshots"), &["context-", "skill-agent-"])? {
            if idx >= boundary {
                changes.push((path, Image::Missing));
            }
        }
        if exists(&dir.join("turn-catalog.json"))? {
            changes.push((dir.join("turn-catalog.json"), Image::Missing));
        }
        changes.push((
            metadata_path,
            Image::Json {
                expected: metadata_bytes,
                updated: serde_json::to_vec(&history.metadata_after(metadata))
                    .map_err(|e| e.to_string())?,
            },
        ));

        let journal = Journal::prepare(&dir, &req, &changes, leaf.clone())?;
        let pending = journal.path(store);
        let done = pending.with_extension("done");
        atomic_write_json(&pending, &serialize_json(&journal, "rollback journal")?)?;
        let recovery_required = |reason: String| {
            json!({
                "status": "recovery_required", "sessionId": sid, "mutationId": journal.id,
                "affectedFiles": restored, "reason": reason,
            })
        };
        let mut switched = false;
        let result = (|| -> Result<(), String> {
            journal.apply(changes, &workspace, &heads)?;
            if let (Some(leaf), Some(switch)) = (leaf, switch) {
                rt.block_on(switch(
                    json!({"request":{"sessionId":sid,"targetEntryId":leaf}}),
                    events.clone(),
                ))?;
                switched = true;
            }
            fs::rename(&pending, &done).map_err(|e| format!("Cannot commit session rollback: {e}"))
        })();
        if let Err(failure) = result {
            if switched {
                return Ok(recovery_required(failure));
            }
            if let Err(undo) = journal.undo().and_then(|_| remove_if_present(&pending)) {
                return Ok(recovery_required(format!(
                    "{failure}; cannot undo staged changes: {undo}"
                )));
            }
            return Err(failure);
        }
        // Garbage collection is never a commit step. No referenced blob is
        // deleted until an interrupted transaction can no longer need it.
        // An uncommitted failure never drops the shared navigation cache.
        if let Err(err) = journal.invalidate_list_cache() {
            return Ok(recovery_required(err));
        }
        if let Err(err) = journal.cleanup().and_then(|_| remove_if_present(&done)) {
            log::warn!(
                "Deferred cleanup of committed session rollback {}: {err}",
                journal.id
            );
        }
        // Only retire index entries. Leave unreachable objects for snapshot
        // maintenance; a sweep here could collect another writer's new blob.
        events.emit("session_rolled_back", json!({
            "session_id":sid, "target_turn_id":req.target_turn_id, "files_count":restored.len(), "session_deleted":false,
        }));
        events.emit(
            "agentic://session-history-changed",
            json!({"sessionId":sid, "settledTurnId":null}),
        );
        Ok(json!({
            "status":"completed", "sessionId":sid, "targetTurnId":req.target_turn_id,
            "boundaryStorageTurnIndex":boundary, "retiredTurnIds":retired,
            "hiddenTurnCount":retired.len(), "changed":true, "restoredFiles":restored,
            "transcript":{"sessionId":sid,"messages":[]}, "composer":{"kind":"preserve"}, "reloadRequired":true,
        }))
    }

    pub(super) fn register(router: &mut DaemonRouter, store: Arc<AiToolsStore>) {
        let live = Arc::new(OnceLock::<Weak<DaemonRouter>>::new());
        let (binding, recovery) = (live.clone(), store.clone());
        // Wait for the complete router (kernel commands are registered later).
        // Recover before the daemon serves its first history load after a crash.
        router.before_ready(move |router, _| {
            let _ = binding.set(Arc::downgrade(router));
            let store = recovery.clone();
            async move {
                store
                    .with_snapshot_blocking(recover)
                    .await
                    .map_err(io::Error::other)
            }
        });
        router.register("rollback_session_to_turn", move |params, events| {
            let store = store.clone();
            let router = live.get().and_then(Weak::upgrade);
            async move {
                let raw = unwrap_request(&params);
                let req: Request = serde_json::from_value(raw.clone())
                    .map_err(|e| format!("Invalid rollback request: {e}"))?;
                crate::sessions::validate_session_id(&req.session_id)?;
                if req.target_turn_id.trim().is_empty() {
                    return Err("A nonempty targetTurnId is required".into());
                }
                crate::kernel::require_native_local_scope(raw)?;
                let (scope, sessions, dir) = resolve(&store, raw, &req).await?;
                store
                    .with_snapshot_blocking(move |store| {
                        rollback(store, req, scope, dir, sessions, router, &events)
                    })
                    .await
            }
        });
    }
}

fn register_snapshot_commands(router: &mut DaemonRouter, store: Arc<AiToolsStore>) {
    {
        let store = Arc::clone(&store);
        router.register("create_file_snapshot", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                store.handle_create_file_snapshot(req, &events).await
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("delete_snapshot_session", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let scope = extract_snapshot_scope(req);
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?
                    .to_string();
                let scope_ws_id = scope.workspace_id.clone();
                let sid = session_id.clone();
                let removed = store
                    .with_snapshot_blocking(move |store| {
                        let mut index = store.load_snapshot_index(&scope);
                        let removed = index.sessions.remove(&sid).is_some();
                        store.save_snapshot_index(&scope, &index)?;
                        store.prune_unreferenced_blobs(&scope.workspace_key, &index);
                        Ok(removed)
                    })
                    .await?;
                events.emit(
                    "snapshot://session_deleted",
                    serde_json::json!({
                        "workspaceId": scope_ws_id,
                        "sessionId": session_id,
                        "removed": removed,
                    }),
                );
                Ok(serde_json::json!({
                    "sessionId": session_id,
                    "removed": removed,
                }))
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("inspect_snapshot_storage", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let period = StoragePeriod::from_str_or_default(get_non_empty_str(req, &["period"]));
                let overview = store
                    .with_snapshot_blocking(move |store| {
                        let root = store.snapshots_root_dir();
                        let now_ms = now_unix_millis();
                        let mut overview = SnapshotStorageOverview::default();

                        let Ok(entries) = fs::read_dir(&root) else {
                            return Ok(overview);
                        };

                        for entry in entries.flatten() {
                            let path = entry.path();
                            if !path.is_dir() {
                                continue;
                            }
                            let bytes = dir_size_bytes(&path);
                            overview.total_bytes = overview.total_bytes.saturating_add(bytes);
                            let index_path = path.join("index.json");
                            if !index_path.exists() {
                                overview.unidentified_bytes =
                                    overview.unidentified_bytes.saturating_add(bytes);
                                continue;
                            }
                            let idx: WorkspaceSnapshotIndex = read_json_or_default(&index_path);
                            let mut candidates = Vec::new();
                            for (sid, sess) in &idx.sessions {
                                if period.includes(sess.updated_at_ms, now_ms) {
                                    candidates.push(SnapshotCandidate {
                                        session_id: sid.clone(),
                                        name: sid.clone(),
                                        active_at: sess.updated_at_ms,
                                        revision: format!("ops-{}", sess.operations.len()),
                                        removed: false,
                                    });
                                }
                            }
                            let estimated = if idx.sessions.is_empty() {
                                0
                            } else {
                                bytes.saturating_mul(candidates.len() as u64)
                                    / (idx.sessions.len() as u64)
                            };
                            let ws_name = Path::new(&idx.workspace_path)
                                .file_name()
                                .and_then(|n| n.to_str())
                                .filter(|s| !s.is_empty())
                                .unwrap_or(&idx.workspace_id)
                                .to_string();
                            overview.workspaces.push(WorkspaceStorageUsage {
                                workspace_id: idx.workspace_id.clone(),
                                name: ws_name,
                                location: if idx.workspace_path.is_empty() {
                                    path.to_string_lossy().into_owned()
                                } else {
                                    idx.workspace_path.clone()
                                },
                                bytes,
                                shared_bytes: 0,
                                estimated_bytes: estimated,
                                removed_estimated_bytes: 0,
                                skipped_sessions: idx.sessions.len().saturating_sub(candidates.len()),
                                candidates,
                                warning: None,
                                unverified_references: false,
                            });
                        }
                        overview
                            .workspaces
                            .sort_by(|a, b| b.bytes.cmp(&a.bytes).then_with(|| a.name.cmp(&b.name)));
                        Ok(overview)
                    })
                    .await?;
                serialize_json(overview, "snapshot storage overview")
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("clean_snapshot_storage", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let workspace_id = get_non_empty_str(req, &["workspaceId", "workspace_id"])
                    .ok_or_else(|| "Missing 'workspaceId' parameter".to_string())?
                    .to_string();
                let period = StoragePeriod::from_str_or_default(get_non_empty_str(req, &["period"]));
                let candidates: Vec<SnapshotCandidate> = req
                    .get("candidates")
                    .cloned()
                    .map(serde_json::from_value)
                    .transpose()
                    .map_err(|err| format!("Invalid 'candidates' parameter: {err}"))?
                    .unwrap_or_default();

                let result = store
                    .with_snapshot_blocking(move |store| {
                        let scope = SnapshotScope {
                            workspace_key: sanitize_path_key(&workspace_id),
                            workspace_id,
                            workspace_path: String::new(),
                        };
                        let ws_dir = store.snapshot_workspace_dir(&scope.workspace_key);
                        let before_bytes = dir_size_bytes(&ws_dir);
                        let mut index = store.load_snapshot_index(&scope);
                        let now_ms = now_unix_millis();

                        let mut result = SnapshotCleanupResult::default();
                        for cand in &candidates {
                            if let Some(sess) = index.sessions.get(&cand.session_id) {
                                if period.includes(sess.updated_at_ms, now_ms) || cand.removed {
                                    index.sessions.remove(&cand.session_id);
                                    result.removed_sessions += 1;
                                } else {
                                    result.skipped_sessions += 1;
                                }
                            } else {
                                result.skipped_sessions += 1;
                            }
                        }
                        if result.removed_sessions > 0 {
                            store.save_snapshot_index(&scope, &index)?;
                            store.prune_unreferenced_blobs(&scope.workspace_key, &index);
                        }
                        let after_bytes = dir_size_bytes(&ws_dir);
                        result.freed_bytes = before_bytes.saturating_sub(after_bytes);
                        Ok(result)
                    })
                    .await?;
                serialize_json(result, "snapshot cleanup result")
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("rollback_session", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let scope = extract_snapshot_scope(req);
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?
                    .to_string();
                let delete_session =
                    get_bool(req, &["deleteSession", "delete_session"]).unwrap_or(false);

                let sid = session_id.clone();
                let restored_files = store
                    .with_snapshot_blocking(move |store| {
                        let mut index = store.load_snapshot_index(&scope);
                        let mut restored_files = Vec::new();

                        if let Some(sess) = index.sessions.get(&sid) {
                            let mut earliest_by_file: BTreeMap<String, (bool, Option<String>)> =
                                BTreeMap::new();
                            for op in &sess.operations {
                                earliest_by_file
                                    .entry(op.file_path.clone())
                                    .or_insert_with(|| (op.before_existed, op.before_blob_id.clone()));
                            }
                            for (file_path, (existed, blob_id)) in earliest_by_file {
                                store.restore_file_state(
                                    &scope.workspace_key,
                                    &index.workspace_path,
                                    &file_path,
                                    existed,
                                    blob_id.as_deref(),
                                )?;
                                restored_files.push(file_path);
                            }
                        }

                        if delete_session {
                            index.sessions.remove(&sid);
                        } else if let Some(sess) = index.sessions.get_mut(&sid) {
                            sess.operations.clear();
                            sess.updated_at_ms = now_unix_millis();
                        }
                        store.save_snapshot_index(&scope, &index)?;
                        store.prune_unreferenced_blobs(&scope.workspace_key, &index);
                        Ok(restored_files)
                    })
                    .await?;

                events.emit(
                    "session_rolled_back",
                    serde_json::json!({
                        "session_id": session_id,
                        "files_count": restored_files.len(),
                        "session_deleted": delete_session,
                    }),
                );

                serialize_json(restored_files, "restored files")
            }
        });
    }

    targeted_rollback::register(router, store.clone());

    {
        let store = Arc::clone(&store);
        router.register("accept_session", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let scope = extract_snapshot_scope(req);
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?
                    .to_string();

                let sid = session_id.clone();
                store
                    .with_snapshot_blocking(move |store| {
                        let mut index = store.load_snapshot_index(&scope);
                        let now_ms = now_unix_millis();

                        if let Some(sess) = index.sessions.get_mut(&sid) {
                            for op in &mut sess.operations {
                                op.accepted = true;
                                index.baselines.insert(
                                    op.file_path.clone(),
                                    BaselineRecord {
                                        file_path: op.file_path.clone(),
                                        blob_id: op.after_blob_id.clone(),
                                        existed: op.after_existed,
                                        updated_at_ms: now_ms,
                                    },
                                );
                            }
                            sess.operations.clear();
                            sess.updated_at_ms = now_ms;
                        }
                        store.save_snapshot_index(&scope, &index)?;
                        store.prune_unreferenced_blobs(&scope.workspace_key, &index);
                        Ok(())
                    })
                    .await?;

                events.emit(
                    "session_accepted",
                    serde_json::json!({ "session_id": session_id }),
                );
                Ok(serde_json::json!({
                    "success": true,
                    "message": "Session changes accepted",
                }))
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("accept_file", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let scope = extract_snapshot_scope(req);
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?
                    .to_string();
                let file_path = get_non_empty_str(req, &["filePath", "file_path"])
                    .ok_or_else(|| "Missing 'filePath' parameter".to_string())?
                    .to_string();

                let sid = session_id.clone();
                let fp = file_path.clone();
                store
                    .with_snapshot_blocking(move |store| {
                        let mut index = store.load_snapshot_index(&scope);
                        let now_ms = now_unix_millis();

                        if let Some(sess) = index.sessions.get_mut(&sid) {
                            if let Some(last_op) =
                                sess.operations.iter().rev().find(|op| op.file_path == fp)
                            {
                                index.baselines.insert(
                                    fp.clone(),
                                    BaselineRecord {
                                        file_path: fp.clone(),
                                        blob_id: last_op.after_blob_id.clone(),
                                        existed: last_op.after_existed,
                                        updated_at_ms: now_ms,
                                    },
                                );
                            }
                            sess.operations.retain(|op| op.file_path != fp);
                            sess.updated_at_ms = now_ms;
                        }
                        store.save_snapshot_index(&scope, &index)?;
                        store.prune_unreferenced_blobs(&scope.workspace_key, &index);
                        Ok(())
                    })
                    .await?;

                events.emit(
                    "file_accepted",
                    serde_json::json!({
                        "session_id": session_id,
                        "file_path": file_path,
                    }),
                );
                Ok(serde_json::json!({
                    "success": true,
                    "message": "File changes accepted",
                }))
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("reject_file", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let scope = extract_snapshot_scope(req);
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?
                    .to_string();
                let file_path = get_non_empty_str(req, &["filePath", "file_path"])
                    .ok_or_else(|| "Missing 'filePath' parameter".to_string())?
                    .to_string();

                let sid = session_id.clone();
                let fp = file_path.clone();
                let restored_files = store
                    .with_snapshot_blocking(move |store| {
                        let mut index = store.load_snapshot_index(&scope);
                        let mut restored_files = Vec::new();

                        if let Some(sess) = index.sessions.get_mut(&sid) {
                            if let Some(first_op) =
                                sess.operations.iter().find(|op| op.file_path == fp)
                            {
                                let existed = first_op.before_existed;
                                let blob_id = first_op.before_blob_id.clone();
                                store.restore_file_state(
                                    &scope.workspace_key,
                                    &index.workspace_path,
                                    &fp,
                                    existed,
                                    blob_id.as_deref(),
                                )?;
                                restored_files.push(fp.clone());
                            }
                            sess.operations.retain(|op| op.file_path != fp);
                            sess.updated_at_ms = now_unix_millis();
                        }
                        store.save_snapshot_index(&scope, &index)?;
                        store.prune_unreferenced_blobs(&scope.workspace_key, &index);
                        Ok(restored_files)
                    })
                    .await?;

                events.emit(
                    "file_rejected",
                    serde_json::json!({
                        "session_id": session_id,
                        "file_path": file_path,
                        "restored_files": restored_files,
                    }),
                );
                Ok(serde_json::json!({
                    "success": true,
                    "message": "File changes rejected",
                }))
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("accept_operation", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let scope = extract_snapshot_scope(req);
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?
                    .to_string();
                let operation_id = get_non_empty_str(req, &["operationId", "operation_id"])
                    .ok_or_else(|| "Missing 'operationId' parameter".to_string())?
                    .to_string();

                let sid = session_id.clone();
                let op_id = operation_id.clone();
                let accepted_file_path = store
                    .with_snapshot_blocking(move |store| {
                        let mut index = store.load_snapshot_index(&scope);
                        let now_ms = now_unix_millis();

                        let (op_idx, file_info) = index
                            .sessions
                            .get(&sid)
                            .and_then(|s| {
                                s.operations.iter().enumerate().find(|(_, o)| o.operation_id == op_id)
                            })
                            .map(|(idx, o)| {
                                (
                                    idx,
                                    (o.file_path.clone(), o.after_blob_id.clone(), o.after_existed),
                                )
                            })
                            .ok_or_else(|| format!("Operation not found: {op_id}"))?;

                        if let Some(sess) = index.sessions.get_mut(&sid) {
                            // Only accept operations for this file up through `op_idx`; preserve
                            // any subsequent pending edits to the same file.
                            let mut current_idx = 0usize;
                            sess.operations.retain(|o| {
                                let keep = o.file_path != file_info.0 || current_idx > op_idx;
                                current_idx += 1;
                                keep
                            });
                            sess.updated_at_ms = now_ms;
                        }
                        index.baselines.insert(
                            file_info.0.clone(),
                            BaselineRecord {
                                file_path: file_info.0.clone(),
                                blob_id: file_info.1,
                                existed: file_info.2,
                                updated_at_ms: now_ms,
                            },
                        );
                        store.save_snapshot_index(&scope, &index)?;
                        store.prune_unreferenced_blobs(&scope.workspace_key, &index);
                        Ok(file_info.0)
                    })
                    .await?;

                events.emit(
                    "operation_accepted",
                    serde_json::json!({
                        "session_id": session_id,
                        "operation_id": operation_id,
                        "file_path": accepted_file_path,
                    }),
                );
                Ok(serde_json::json!({
                    "success": true,
                    "message": "Operation accepted",
                }))
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("reject_operation", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let scope = extract_snapshot_scope(req);
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?
                    .to_string();
                let operation_id = get_non_empty_str(req, &["operationId", "operation_id"])
                    .ok_or_else(|| "Missing 'operationId' parameter".to_string())?
                    .to_string();

                let sid = session_id.clone();
                let op_id = operation_id.clone();
                let rejected_file_path = store
                    .with_snapshot_blocking(move |store| {
                        let mut index = store.load_snapshot_index(&scope);
                        let op_info = index
                            .sessions
                            .get(&sid)
                            .and_then(|s| s.operations.iter().find(|o| o.operation_id == op_id))
                            .map(|o| (o.file_path.clone(), o.before_existed, o.before_blob_id.clone()))
                            .ok_or_else(|| format!("Operation not found: {op_id}"))?;

                        store.restore_file_state(
                            &scope.workspace_key,
                            &index.workspace_path,
                            &op_info.0,
                            op_info.1,
                            op_info.2.as_deref(),
                        )?;
                        if let Some(sess) = index.sessions.get_mut(&sid) {
                            sess.operations.retain(|o| o.operation_id != op_id);
                            sess.updated_at_ms = now_unix_millis();
                        }
                        store.save_snapshot_index(&scope, &index)?;
                        store.prune_unreferenced_blobs(&scope.workspace_key, &index);
                        Ok(op_info.0)
                    })
                    .await?;

                events.emit(
                    "operation_rejected",
                    serde_json::json!({
                        "session_id": session_id,
                        "operation_id": operation_id,
                        "file_path": rejected_file_path,
                        "restored_files": [rejected_file_path],
                    }),
                );
                Ok(serde_json::json!({
                    "success": true,
                    "message": "Operation rejected",
                }))
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("get_session_files", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let scope = extract_snapshot_scope(req);
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?
                    .to_string();
                let files = store
                    .with_snapshot_blocking(move |store| {
                        let index = store.load_snapshot_index(&scope);
                        let files: BTreeSet<String> = index
                            .sessions
                            .get(&session_id)
                            .map(|s| s.operations.iter().map(|o| o.file_path.clone()).collect())
                            .unwrap_or_default();
                        Ok(files.into_iter().collect::<Vec<_>>())
                    })
                    .await?;
                serialize_json(files, "session files")
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("get_session_turns", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let scope = extract_snapshot_scope(req);
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?
                    .to_string();
                let turns = store
                    .with_snapshot_blocking(move |store| {
                        let index = store.load_snapshot_index(&scope);
                        let turns: BTreeSet<usize> = index
                            .sessions
                            .get(&session_id)
                            .map(|s| s.operations.iter().map(|o| o.turn_index).collect())
                            .unwrap_or_default();
                        Ok(turns.into_iter().collect::<Vec<_>>())
                    })
                    .await?;
                serialize_json(turns, "session turns")
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("get_turn_files", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let scope = extract_snapshot_scope(req);
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?
                    .to_string();
                let turn_index = get_usize(req, &["turnIndex", "turn_index"])
                    .ok_or_else(|| "Missing 'turnIndex' parameter".to_string())?;
                let files = store
                    .with_snapshot_blocking(move |store| {
                        let index = store.load_snapshot_index(&scope);
                        let files: BTreeSet<String> = index
                            .sessions
                            .get(&session_id)
                            .map(|s| {
                                s.operations
                                    .iter()
                                    .filter(|o| o.turn_index == turn_index)
                                    .map(|o| o.file_path.clone())
                                    .collect()
                            })
                            .unwrap_or_default();
                        Ok(files.into_iter().collect::<Vec<_>>())
                    })
                    .await?;
                serialize_json(files, "turn files")
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("get_file_diff", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let scope = extract_snapshot_scope(req);
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?
                    .to_string();
                let file_path = get_non_empty_str(req, &["filePath", "file_path"])
                    .ok_or_else(|| "Missing 'filePath' parameter".to_string())?
                    .to_string();
                let operation_id =
                    get_non_empty_str(req, &["operationId", "operation_id"]).map(str::to_string);

                let fp = file_path.clone();
                let (original, modified, anchor_line) = store
                    .with_snapshot_blocking(move |store| {
                        let index = store.load_snapshot_index(&scope);
                        let (original, modified) = compute_session_file_contents(
                            store,
                            &scope.workspace_key,
                            &index,
                            &session_id,
                            &fp,
                            operation_id.as_deref(),
                        );
                        let anchor_line = first_changed_line(&original, &modified);
                        Ok((original, modified, anchor_line))
                    })
                    .await?;
                Ok(serde_json::json!({
                    "file_path": file_path,
                    "original_content": original,
                    "modified_content": modified,
                    "anchor_line": anchor_line,
                }))
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("get_operation_diff", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let scope = extract_snapshot_scope(req);
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?
                    .to_string();
                let file_path = get_non_empty_str(req, &["filePath", "file_path"])
                    .ok_or_else(|| "Missing 'filePath' parameter".to_string())?
                    .to_string();
                let operation_id =
                    get_non_empty_str(req, &["operationId", "operation_id"]).map(str::to_string);

                let fp = file_path.clone();
                let (original, modified, anchor_line) = store
                    .with_snapshot_blocking(move |store| {
                        let index = store.load_snapshot_index(&scope);
                        let (original, modified) = compute_session_file_contents(
                            store,
                            &scope.workspace_key,
                            &index,
                            &session_id,
                            &fp,
                            operation_id.as_deref(),
                        );
                        let anchor_line = first_changed_line(&original, &modified);
                        Ok((original, modified, anchor_line))
                    })
                    .await?;
                Ok(serde_json::json!({
                    "filePath": file_path,
                    "originalContent": original,
                    "modifiedContent": modified,
                    "anchorLine": anchor_line,
                }))
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("get_session_file_diff_stats", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let scope = extract_snapshot_scope(req);
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?
                    .to_string();
                let file_path = get_non_empty_str(req, &["filePath", "file_path"])
                    .ok_or_else(|| "Missing 'filePath' parameter".to_string())?
                    .to_string();

                let stats = store
                    .with_snapshot_blocking(move |store| {
                        let index = store.load_snapshot_index(&scope);
                        let (original, modified) = compute_session_file_contents(
                            store,
                            &scope.workspace_key,
                            &index,
                            &session_id,
                            &file_path,
                            None,
                        );
                        let diff =
                            compute_line_diff(&original, &modified, &DiffOptions::default());
                        let change_kind = index
                            .sessions
                            .get(&session_id)
                            .and_then(|s| s.operations.iter().find(|o| o.file_path == file_path))
                            .map(|o| o.operation_type.clone())
                            .unwrap_or_else(|| "modify".to_string());

                        Ok(SessionFileDiffStats {
                            file_path,
                            lines_added: diff.additions,
                            lines_removed: diff.deletions,
                            approximate: false,
                            change_kind,
                        })
                    })
                    .await?;
                serialize_json(stats, "session file diff stats")
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("get_operation_summary", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let scope = extract_snapshot_scope(req);
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?
                    .to_string();
                let operation_id = get_non_empty_str(req, &["operationId", "operation_id"])
                    .ok_or_else(|| "Missing 'operationId' parameter".to_string())?
                    .to_string();

                store
                    .with_snapshot_blocking(move |store| {
                        let index = store.load_snapshot_index(&scope);
                        let op = index
                            .sessions
                            .get(&session_id)
                            .and_then(|s| s.operations.iter().find(|o| o.operation_id == operation_id))
                            .ok_or_else(|| format!("Operation not found: {operation_id}"))?;

                        Ok(serde_json::json!({
                            "operationId": op.operation_id,
                            "sessionId": op.session_id,
                            "turnIndex": op.turn_index,
                            "seqInTurn": op.seq_in_turn,
                            "filePath": op.file_path,
                            "operationType": op.operation_type,
                            "toolName": op.tool_name,
                            "linesAdded": op.lines_added,
                            "linesRemoved": op.lines_removed,
                        }))
                    })
                    .await
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("get_session_operations", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let scope = extract_snapshot_scope(req);
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?
                    .to_string();

                let ops = store
                    .with_snapshot_blocking(move |store| {
                        let index = store.load_snapshot_index(&scope);
                        let ops: Vec<Value> = index
                            .sessions
                            .get(&session_id)
                            .map(|s| {
                                s.operations
                                    .iter()
                                    .map(|op| {
                                        let ts = DateTime::from_timestamp(
                                            op.timestamp_secs as i64,
                                            op.timestamp_nanos,
                                        )
                                        .unwrap_or_else(Utc::now)
                                        .to_rfc3339();
                                        serde_json::json!({
                                            "operation_id": op.operation_id,
                                            "session_id": op.session_id,
                                            "turn_index": op.turn_index,
                                            "seq_in_turn": op.seq_in_turn,
                                            "file_path": op.file_path,
                                            "tool_name": op.tool_name,
                                            "operation_type": op.operation_type,
                                            "status": if op.accepted { "accepted" } else { "applied" },
                                            "timestamp": ts,
                                            "diff_summary": {
                                                "lines_added": op.lines_added,
                                                "lines_removed": op.lines_removed,
                                                "blocks_changed": op.lines_modified,
                                            }
                                        })
                                    })
                                    .collect()
                            })
                            .unwrap_or_default();
                        Ok(ops)
                    })
                    .await?;
                Ok(Value::Array(ops))
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("get_session_stats", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let scope = extract_snapshot_scope(req);
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?
                    .to_string();

                let sid = session_id.clone();
                let (files, turns, changes) = store
                    .with_snapshot_blocking(move |store| {
                        let index = store.load_snapshot_index(&scope);
                        Ok(match index.sessions.get(&sid) {
                            Some(sess) => {
                                let f: HashSet<&str> =
                                    sess.operations.iter().map(|o| o.file_path.as_str()).collect();
                                let t: HashSet<usize> =
                                    sess.operations.iter().map(|o| o.turn_index).collect();
                                (f.len(), t.len(), sess.operations.len())
                            }
                            None => (0, 0, 0),
                        })
                    })
                    .await?;
                Ok(serde_json::json!({
                    "session_id": session_id,
                    "total_files": files,
                    "total_turns": turns,
                    "total_changes": changes,
                }))
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("get_snapshot_system_stats", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let git_isolated = store.isolated_checkout_branch(req).await.is_ok();
                let scope = extract_snapshot_scope(req);
                store
                    .with_snapshot_blocking(move |store| {
                        let index = store.load_snapshot_index(&scope);
                        let ws_dir = store.snapshot_workspace_dir(&scope.workspace_key);
                        let total_ops: usize =
                            index.sessions.values().map(|s| s.operations.len()).sum();
                        Ok(serde_json::json!({
                            "git_isolated": git_isolated,
                            "openbitfun_dir": ws_dir.to_string_lossy(),
                            "total_sessions": index.sessions.len(),
                            "total_operations": total_ops,
                            "total_bytes": dir_size_bytes(&ws_dir),
                        }))
                    })
                    .await
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("get_snapshot_sessions", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let scope = extract_snapshot_scope(req);
                let sessions = store
                    .with_snapshot_blocking(move |store| {
                        let index = store.load_snapshot_index(&scope);
                        Ok(index.sessions.keys().cloned().collect::<Vec<_>>())
                    })
                    .await?;
                serialize_json(sessions, "snapshot sessions")
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("check_git_isolation", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                Ok(match store.isolated_checkout_branch(unwrap_request(&params)).await {
                    Ok(branch) => serde_json::json!({
                        "git_isolated": true,
                        "branch": branch,
                        "message": "Linked worktree with a dedicated branch or detached HEAD",
                    }),
                    Err(err) => {
                        // Shared Git helpers return structured worktree errors; keep the human
                        // message readable for snapshot clients that don't understand that shape.
                        let detail = serde_json::from_str::<Value>(&err).unwrap_or(Value::Null);
                        serde_json::json!({
                            "git_isolated": false,
                            "message": detail["message"].as_str().unwrap_or(&err),
                        })
                    }
                })
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("get_file_change_history", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let scope = extract_snapshot_scope(req);
                let file_path = get_non_empty_str(req, &["filePath", "file_path"])
                    .ok_or_else(|| "Missing 'filePath' parameter".to_string())?
                    .to_string();
                let history = store
                    .with_snapshot_blocking(move |store| {
                        let index = store.load_snapshot_index(&scope);
                        let mut history = Vec::new();
                        for sess in index.sessions.values() {
                            for op in &sess.operations {
                                if op.file_path == file_path {
                                    history.push(serde_json::json!({
                                        "session_id": op.session_id,
                                        "turn_index": op.turn_index,
                                        "snapshot_id": op
                                            .before_blob_id
                                            .clone()
                                            .unwrap_or_else(|| format!("empty_snapshot_{}", op.operation_id)),
                                        "timestamp": {
                                            "secs_since_epoch": op.timestamp_secs,
                                            "nanos_since_epoch": op.timestamp_nanos,
                                        },
                                        "operation_type": op.operation_type,
                                        "tool_name": op.tool_name,
                                    }));
                                }
                            }
                        }
                        Ok(history)
                    })
                    .await?;
                Ok(Value::Array(history))
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("get_all_modified_files", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let scope = extract_snapshot_scope(req);
                let files = store
                    .with_snapshot_blocking(move |store| {
                        let index = store.load_snapshot_index(&scope);
                        let mut files = BTreeSet::new();
                        for sess in index.sessions.values() {
                            for op in &sess.operations {
                                files.insert(op.file_path.clone());
                            }
                        }
                        Ok(files.into_iter().collect::<Vec<_>>())
                    })
                    .await?;
                serialize_json(files, "all modified files")
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("get_baseline_snapshot_diff", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let scope = extract_snapshot_scope(req);
                let file_path = get_non_empty_str(req, &["filePath", "file_path"])
                    .ok_or_else(|| "Missing 'filePath' parameter".to_string())?
                    .to_string();
                store
                    .with_snapshot_blocking(move |store| {
                        let index = store.load_snapshot_index(&scope);
                        let baseline = index
                            .baselines
                            .get(&file_path)
                            .map(|b| {
                                if b.existed {
                                    store.read_snapshot_blob(
                                        &scope.workspace_key,
                                        b.blob_id.as_deref(),
                                    )
                                } else {
                                    String::new()
                                }
                            })
                            .unwrap_or_default();
                        let disk_path =
                            resolve_snapshot_disk_path(&index.workspace_path, &file_path);
                        let current = fs::read_to_string(&disk_path).unwrap_or_default();
                        Ok(serde_json::json!({
                            "filePath": file_path,
                            "originalContent": baseline,
                            "modifiedContent": current,
                        }))
                    })
                    .await
            }
        });
    }
}

fn compute_session_file_contents(
    store: &AiToolsStore,
    workspace_key: &str,
    index: &WorkspaceSnapshotIndex,
    session_id: &str,
    file_path: &str,
    operation_id: Option<&str>,
) -> (String, String) {
    if let Some(sess) = index.sessions.get(session_id) {
        if let Some(op_id) = operation_id {
            if let Some(op) = sess.operations.iter().find(|o| o.operation_id == op_id) {
                let original = if op.before_existed {
                    store.read_snapshot_blob(workspace_key, op.before_blob_id.as_deref())
                } else {
                    String::new()
                };
                let modified = if op.after_existed {
                    store.read_snapshot_blob(workspace_key, op.after_blob_id.as_deref())
                } else {
                    String::new()
                };
                return (original, modified);
            }
        }
        let matching: Vec<&SnapshotOperationRecord> = sess
            .operations
            .iter()
            .filter(|o| o.file_path == file_path)
            .collect();
        if let (Some(first), Some(last)) = (matching.first(), matching.last()) {
            let original = if first.before_existed {
                store.read_snapshot_blob(workspace_key, first.before_blob_id.as_deref())
            } else {
                String::new()
            };
            let disk_path = resolve_snapshot_disk_path(&index.workspace_path, file_path);
            let modified = fs::read_to_string(&disk_path).unwrap_or_else(|_| {
                if last.after_existed {
                    store.read_snapshot_blob(workspace_key, last.after_blob_id.as_deref())
                } else {
                    String::new()
                }
            });
            return (original, modified);
        }
    }
    let disk_path = resolve_snapshot_disk_path(&index.workspace_path, file_path);
    let current = fs::read_to_string(&disk_path).unwrap_or_default();
    (current.clone(), current)
}

fn register_worktree_commands(router: &mut DaemonRouter, store: Arc<AiToolsStore>) {
    // NOTE: `git_list_worktrees`, `git_add_worktree`, and `git_remove_worktree`
    // are intentionally NOT registered here because `git.rs` already owns them.

    {
        let store = Arc::clone(&store);
        router.register("worktree_list", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let project_path = get_non_empty_str(
                    req,
                    &[
                        "projectWorkspacePath",
                        "project_workspace_path",
                        "repositoryPath",
                        "path",
                    ],
                )
                .ok_or_else(|| {
                    worktree_error_json("invalid_path", "Missing 'projectWorkspacePath' parameter")
                })?;
                let repo_root = resolve_git_toplevel(Path::new(project_path)).await?;
                let _guard = store.worktree_lock.lock().await;
                let registry = store.load_worktree_registry_async().await?;
                let summaries = store.build_worktree_summaries(&repo_root, &registry).await?;
                serialize_json(summaries, "worktree list")
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("worktree_status", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let project_path = get_non_empty_str(
                    req,
                    &[
                        "projectWorkspacePath",
                        "project_workspace_path",
                        "workspacePath",
                        "workspace_path",
                        "path",
                    ],
                )
                .ok_or_else(|| {
                    worktree_error_json("invalid_path", "Missing 'projectWorkspacePath' parameter")
                })?;

                let norm_input = normalize_path_string(project_path);
                let dir = Path::new(project_path);
                let Ok(repo_root) = resolve_git_toplevel(dir).await else {
                    // Gracefully degrade on plain non-git folders (never reject).
                    return serialize_json(
                        WorktreeStatus {
                            workspace_path: norm_input,
                            repository_root: None,
                            is_git_repository: false,
                            current_branch: None,
                            detached_head: None,
                            managed_worktree: None,
                            is_isolated: false,
                        },
                        "worktree status",
                    );
                };

                let branch_out =
                    run_git_async(dir, &["symbolic-ref", "--short", "-q", "HEAD"]).await?;
                let (current_branch, detached_head) = if branch_out.success
                    && !branch_out.stdout.trim().is_empty()
                {
                    (Some(branch_out.stdout.trim().to_string()), None)
                } else {
                    let head_out = run_git_async(dir, &["rev-parse", "--short", "HEAD"]).await?;
                    let sha = head_out
                        .success
                        .then(|| head_out.stdout.trim().to_string())
                        .filter(|s| !s.is_empty());
                    (None, sha)
                };

                let _guard = store.worktree_lock.lock().await;
                let registry = store.load_worktree_registry_async().await?;
                let main_root = registry
                    .entries
                    .iter()
                    .find(|e| paths_equal(&e.path, &norm_input))
                    .map(|e| e.project_workspace_path.clone())
                    .unwrap_or(repo_root);
                let summaries = store.build_worktree_summaries(&main_root, &registry).await?;
                let managed_worktree = summaries.into_iter().find(|wt| {
                    !wt.is_main
                        && wt.lifecycle != WorktreeLifecycle::External
                        && paths_equal(&wt.path, &norm_input)
                });
                let is_isolated = managed_worktree.is_some();

                serialize_json(
                    WorktreeStatus {
                        workspace_path: norm_input,
                        repository_root: Some(main_root),
                        is_git_repository: true,
                        current_branch,
                        detached_head,
                        managed_worktree,
                        is_isolated,
                    },
                    "worktree status",
                )
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("worktree_list_projects", move |_params, _events| {
            let store = Arc::clone(&store);
            async move {
                let _guard = store.worktree_lock.lock().await;
                let registry = store.load_worktree_registry_async().await?;
                let mut grouped: BTreeMap<String, Option<String>> = BTreeMap::new();
                for entry in &registry.entries {
                    grouped
                        .entry(entry.project_workspace_path.clone())
                        .or_insert_with(|| entry.project_workspace_id.clone());
                }
                let mut projects = Vec::new();
                for (project_path, project_id) in grouped {
                    if let Ok(worktrees) =
                        store.build_worktree_summaries(&project_path, &registry).await
                    {
                        projects.push(WorktreeProjectSummary {
                            project_workspace_id: project_id,
                            project_workspace_path: project_path,
                            worktrees,
                        });
                    }
                }
                serialize_json(projects, "worktree projects")
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("worktree_create", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let result = store.create_managed_worktree(req, &events).await?;
                serialize_json(result, "worktree create result")
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("worktree_create_branch", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let project_path = get_non_empty_str(
                    req,
                    &["projectWorkspacePath", "project_workspace_path", "path"],
                )
                .ok_or_else(|| {
                    worktree_error_json("invalid_path", "Missing 'projectWorkspacePath' parameter")
                })?;
                let worktree_id = get_non_empty_str(req, &["worktreeId", "worktree_id"])
                    .ok_or_else(|| {
                        worktree_error_json("worktree_not_found", "Missing 'worktreeId' parameter")
                    })?;
                let branch = get_non_empty_str(req, &["branch", "branchName", "branch_name"])
                    .ok_or_else(|| {
                        worktree_error_json("invalid_path", "Missing 'branch' parameter")
                    })?;

                let repo_root = resolve_git_toplevel(Path::new(project_path)).await?;
                let _guard = store.worktree_lock.lock().await;
                let mut registry = store.load_worktree_registry_async().await?;
                let entry_idx = registry
                    .entries
                    .iter()
                    .position(|e| e.worktree_id == worktree_id)
                    .ok_or_else(|| {
                        worktree_error_json(
                            "worktree_not_found",
                            format!("Worktree not found: {worktree_id}"),
                        )
                    })?;
                if git_branch_exists(Path::new(&repo_root), branch).await {
                    return Err(worktree_error_json(
                        "branch_exists",
                        format!("Branch already exists: {branch}"),
                    ));
                }

                let wt_path = registry.entries[entry_idx].path.clone();
                let out =
                    run_git_async(Path::new(&wt_path), &["checkout", "-b", branch]).await?;
                if !out.success {
                    return Err(worktree_error_json(
                        "git_failed",
                        format!("Failed to create branch '{branch}': {}", out.stderr.trim()),
                    ));
                }

                registry.entries[entry_idx].branch = Some(branch.to_string());
                store.save_worktree_registry_async(&registry).await?;

                let summaries = store.build_worktree_summaries(&repo_root, &registry).await?;
                let worktree = summaries
                    .into_iter()
                    .find(|w| w.worktree_id == worktree_id)
                    .ok_or_else(|| {
                        worktree_error_json("worktree_not_found", "Worktree disappeared")
                    })?;

                events.emit(
                    "worktree://changed",
                    serde_json::json!({ "projectWorkspacePath": repo_root }),
                );
                serialize_json(WorktreeMutationResult { worktree }, "worktree mutation")
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("worktree_promote", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let project_path = get_non_empty_str(
                    req,
                    &["projectWorkspacePath", "project_workspace_path", "path"],
                )
                .ok_or_else(|| {
                    worktree_error_json("invalid_path", "Missing 'projectWorkspacePath' parameter")
                })?;
                let worktree_id = get_non_empty_str(req, &["worktreeId", "worktree_id"])
                    .ok_or_else(|| {
                        worktree_error_json("worktree_not_found", "Missing 'worktreeId' parameter")
                    })?;

                let repo_root = resolve_git_toplevel(Path::new(project_path)).await?;
                let _guard = store.worktree_lock.lock().await;
                let mut registry = store.load_worktree_registry_async().await?;
                let entry = registry
                    .entries
                    .iter_mut()
                    .find(|e| e.worktree_id == worktree_id)
                    .ok_or_else(|| {
                        worktree_error_json(
                            "worktree_not_found",
                            format!("Worktree not found: {worktree_id}"),
                        )
                    })?;
                entry.lifecycle = WorktreeLifecycle::Permanent;
                store.save_worktree_registry_async(&registry).await?;

                let summaries = store.build_worktree_summaries(&repo_root, &registry).await?;
                let worktree = summaries
                    .into_iter()
                    .find(|w| w.worktree_id == worktree_id)
                    .ok_or_else(|| {
                        worktree_error_json("worktree_not_found", "Worktree not found after promote")
                    })?;

                events.emit(
                    "worktree://changed",
                    serde_json::json!({ "projectWorkspacePath": repo_root }),
                );
                serialize_json(WorktreeMutationResult { worktree }, "worktree mutation")
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("worktree_remove", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let project_path = get_non_empty_str(
                    req,
                    &["projectWorkspacePath", "project_workspace_path", "path"],
                )
                .ok_or_else(|| {
                    worktree_error_json("invalid_path", "Missing 'projectWorkspacePath' parameter")
                })?;
                let worktree_id = get_non_empty_str(req, &["worktreeId", "worktree_id"])
                    .ok_or_else(|| {
                        worktree_error_json("worktree_not_found", "Missing 'worktreeId' parameter")
                    })?;
                let force = get_bool(req, &["force"]).unwrap_or(false);

                let repo_root = resolve_git_toplevel(Path::new(project_path)).await?;
                let _guard = store.worktree_lock.lock().await;
                let mut registry = store.load_worktree_registry_async().await?;

                let wt_path = registry
                    .entries
                    .iter()
                    .find(|e| e.worktree_id == worktree_id)
                    .map(|e| e.path.clone())
                    .or_else(|| {
                        let p = Path::new(worktree_id);
                        p.exists().then(|| normalize_path_string(worktree_id))
                    })
                    .ok_or_else(|| {
                        worktree_error_json(
                            "worktree_not_found",
                            format!("Worktree not found: {worktree_id}"),
                        )
                    })?;

                if Path::new(&wt_path).exists() {
                    if !force && is_worktree_dirty(Path::new(&wt_path)).await {
                        return Err(worktree_error_json(
                            "dirty_worktree",
                            format!("Worktree '{worktree_id}' has uncommitted changes"),
                        ));
                    }
                    let args: Vec<&str> = if force {
                        vec!["worktree", "remove", "--force", &wt_path]
                    } else {
                        vec!["worktree", "remove", &wt_path]
                    };
                    let out = run_git_async(Path::new(&repo_root), &args).await?;
                    if !out.success {
                        return Err(worktree_error_json(
                            "git_failed",
                            format!("Failed to remove worktree: {}", out.stderr.trim()),
                        ));
                    }
                } else {
                    let _ = run_git_async(Path::new(&repo_root), &["worktree", "prune"]).await;
                }

                registry.entries.retain(|e| e.worktree_id != worktree_id);
                registry.request_receipts.retain(|_, v| v != worktree_id);
                store.save_worktree_registry_async(&registry).await?;

                events.emit(
                    "worktree://changed",
                    serde_json::json!({ "projectWorkspacePath": repo_root }),
                );
                serialize_json(
                    WorktreeRemoveResult {
                        worktree_id: worktree_id.to_string(),
                        removed: true,
                    },
                    "worktree remove result",
                )
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("worktree_recreate", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let project_path = get_non_empty_str(
                    req,
                    &["projectWorkspacePath", "project_workspace_path", "path"],
                )
                .ok_or_else(|| {
                    worktree_error_json("invalid_path", "Missing 'projectWorkspacePath' parameter")
                })?;
                let worktree_id = get_non_empty_str(req, &["worktreeId", "worktree_id"])
                    .ok_or_else(|| {
                        worktree_error_json("worktree_not_found", "Missing 'worktreeId' parameter")
                    })?;

                let repo_root = resolve_git_toplevel(Path::new(project_path)).await?;
                let _guard = store.worktree_lock.lock().await;
                let registry = store.load_worktree_registry_async().await?;
                let entry = registry
                    .entries
                    .iter()
                    .find(|e| e.worktree_id == worktree_id)
                    .cloned()
                    .ok_or_else(|| {
                        worktree_error_json(
                            "worktree_not_found",
                            format!("Worktree not found: {worktree_id}"),
                        )
                    })?;

                if !Path::new(&entry.path).exists() {
                    let _ = run_git_async(Path::new(&repo_root), &["worktree", "prune"]).await;
                    let add_out = if let Some(ref branch) = entry.branch {
                        if git_branch_exists(Path::new(&repo_root), branch).await {
                            run_git_async(
                                Path::new(&repo_root),
                                &["worktree", "add", &entry.path, branch],
                            )
                            .await?
                        } else {
                            run_git_async(
                                Path::new(&repo_root),
                                &["worktree", "add", "-b", branch, &entry.path, &entry.base_commit],
                            )
                            .await?
                        }
                    } else {
                        run_git_async(
                            Path::new(&repo_root),
                            &["worktree", "add", "--detach", &entry.path, &entry.base_commit],
                        )
                        .await?
                    };
                    if !add_out.success {
                        return Err(worktree_error_json(
                            "git_failed",
                            format!("Failed to recreate worktree: {}", add_out.stderr.trim()),
                        ));
                    }
                }

                let summaries = store.build_worktree_summaries(&repo_root, &registry).await?;
                let worktree = summaries
                    .into_iter()
                    .find(|w| w.worktree_id == worktree_id)
                    .ok_or_else(|| {
                        worktree_error_json("worktree_not_found", "Recreated worktree not listed")
                    })?;

                events.emit(
                    "worktree://changed",
                    serde_json::json!({ "projectWorkspacePath": repo_root }),
                );
                serialize_json(WorktreeMutationResult { worktree }, "worktree recreate result")
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("worktree_bind_session", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| {
                        worktree_error_json("invalid_path", "Missing 'sessionId' parameter")
                    })?
                    .to_string();
                let enabled = get_bool(req, &["enabled"]).unwrap_or(true);
                let project_workspace_id =
                    get_non_empty_str(req, &["projectWorkspaceId", "project_workspace_id"])
                        .map(str::to_string);
                let project_path_raw = get_non_empty_str(
                    req,
                    &["projectWorkspacePath", "project_workspace_path", "path"],
                )
                .ok_or_else(|| {
                    worktree_error_json("invalid_path", "Missing 'projectWorkspacePath' parameter")
                })?;
                let repo_root = resolve_git_toplevel(Path::new(project_path_raw)).await?;

                if enabled {
                    // Check if already bound to a managed worktree in this repo.
                    let existing_binding = {
                        let _guard = store.worktree_lock.lock().await;
                        let registry = store.load_worktree_registry_async().await?;
                        registry
                            .entries
                            .iter()
                            .find(|e| {
                                paths_equal(&e.project_workspace_path, &repo_root)
                                    && e.session_ids.contains(&session_id)
                            })
                            .cloned()
                    };

                    if let Some(entry) = existing_binding {
                        return serialize_json(
                            WorktreeSessionBindingResult {
                                project_workspace_id,
                                session_id,
                                workspace_path: entry.path.clone(),
                                project_workspace_path: repo_root,
                                workspace_id: entry.project_workspace_id,
                                execution_target: SessionExecutionTarget {
                                    kind: SessionExecutionTargetKind::ManagedWorktree,
                                    worktree_id: Some(entry.worktree_id),
                                    root_path: entry.path,
                                    base_ref: entry.base_ref,
                                    base_commit: Some(entry.base_commit),
                                    branch: entry.branch,
                                    lifecycle: Some(entry.lifecycle),
                                },
                                retained_worktree_path: None,
                            },
                            "worktree session binding",
                        );
                    }

                    let created = store.create_managed_worktree(req, &events).await?;
                    {
                        let _guard = store.worktree_lock.lock().await;
                        let mut registry = store.load_worktree_registry_async().await?;
                        if let Some(entry) = registry
                            .entries
                            .iter_mut()
                            .find(|e| e.worktree_id == created.worktree.worktree_id)
                        {
                            if !entry.session_ids.contains(&session_id) {
                                entry.session_ids.push(session_id.clone());
                            }
                            store.save_worktree_registry_async(&registry).await?;
                        }
                    }

                    return serialize_json(
                        WorktreeSessionBindingResult {
                            project_workspace_id: project_workspace_id.clone(),
                            session_id,
                            workspace_path: created.worktree.path,
                            project_workspace_path: repo_root,
                            workspace_id: project_workspace_id,
                            execution_target: created.execution_target,
                            retained_worktree_path: None,
                        },
                        "worktree session binding",
                    );
                }

                // Disable isolation: unbind session and remove clean unshared managed worktree.
                let mut retained_path: Option<String> = None;
                {
                    let _guard = store.worktree_lock.lock().await;
                    let mut registry = store.load_worktree_registry_async().await?;
                    let mut remove_worktree_id: Option<(String, String)> = None;

                    for entry in &mut registry.entries {
                        if paths_equal(&entry.project_workspace_path, &repo_root)
                            && entry.session_ids.contains(&session_id)
                        {
                            entry.session_ids.retain(|s| s != &session_id);
                            if entry.session_ids.is_empty()
                                && entry.lifecycle == WorktreeLifecycle::Managed
                            {
                                if is_worktree_dirty(Path::new(&entry.path)).await {
                                    retained_path = Some(entry.path.clone());
                                } else {
                                    remove_worktree_id =
                                        Some((entry.worktree_id.clone(), entry.path.clone()));
                                }
                            }
                        }
                    }

                    if let Some((wt_id, wt_path)) = remove_worktree_id {
                        if Path::new(&wt_path).exists() {
                            let _ = run_git_async(
                                Path::new(&repo_root),
                                &["worktree", "remove", &wt_path],
                            )
                            .await;
                        }
                        registry.entries.retain(|e| e.worktree_id != wt_id);
                    }
                    store.save_worktree_registry_async(&registry).await?;
                }

                events.emit(
                    "worktree://changed",
                    serde_json::json!({ "projectWorkspacePath": repo_root }),
                );
                serialize_json(
                    WorktreeSessionBindingResult {
                        project_workspace_id: project_workspace_id.clone(),
                        session_id,
                        workspace_path: repo_root.clone(),
                        project_workspace_path: repo_root.clone(),
                        workspace_id: project_workspace_id,
                        execution_target: SessionExecutionTarget {
                            kind: SessionExecutionTargetKind::Local,
                            worktree_id: None,
                            root_path: repo_root,
                            base_ref: None,
                            base_commit: None,
                            branch: None,
                            lifecycle: None,
                        },
                        retained_worktree_path: retained_path,
                    },
                    "worktree session binding",
                )
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("worktree_prune", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let project_path = get_non_empty_str(
                    req,
                    &[
                        "projectWorkspacePath",
                        "project_workspace_path",
                        "repositoryPath",
                        "path",
                    ],
                )
                .ok_or_else(|| {
                    worktree_error_json("invalid_path", "Missing 'projectWorkspacePath' parameter")
                })?;

                let repo_root = resolve_git_toplevel(Path::new(project_path)).await?;
                let out = run_git_async(Path::new(&repo_root), &["worktree", "prune", "--verbose"])
                    .await?;
                if !out.success {
                    return Err(worktree_error_json(
                        "git_failed",
                        format!("git worktree prune failed: {}", out.stderr.trim()),
                    ));
                }

                let mut removed_ids = Vec::new();
                {
                    let _guard = store.worktree_lock.lock().await;
                    let mut registry = store.load_worktree_registry_async().await?;
                    registry.entries.retain(|entry| {
                        let stale = paths_equal(&entry.project_workspace_path, &repo_root)
                            && !Path::new(&entry.path).exists();
                        if stale {
                            removed_ids.push(entry.worktree_id.clone());
                        }
                        !stale
                    });
                    store.save_worktree_registry_async(&registry).await?;
                }

                events.emit(
                    "worktree://changed",
                    serde_json::json!({ "projectWorkspacePath": repo_root }),
                );
                Ok(serde_json::json!({
                    "pruned": true,
                    "removedWorktreeIds": removed_ids,
                    "output": out.stdout.trim(),
                }))
            }
        });
    }
}

fn register_token_usage_commands(router: &mut DaemonRouter, store: Arc<AiToolsStore>) {
    {
        let store = Arc::clone(&store);
        router.register("get_token_usage_statistics", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let stats = store.get_token_usage_statistics(req).await?;
                serialize_json(stats, "token usage statistics")
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("record_token_usage", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let model_config_id =
                    get_non_empty_str(req, &["modelConfigId", "model_config_id", "modelId"])
                        .unwrap_or("")
                        .to_string();
                let effective_model_name = get_non_empty_str(
                    req,
                    &[
                        "effectiveModelName",
                        "effective_model_name",
                        "modelName",
                        "model_name",
                        "model",
                    ],
                )
                .unwrap_or_else(|| {
                    if model_config_id.is_empty() {
                        "unknown"
                    } else {
                        model_config_id.as_str()
                    }
                })
                .to_string();
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .unwrap_or_default()
                    .to_string();
                let turn_id = get_non_empty_str(req, &["turnId", "turn_id"])
                    .unwrap_or("")
                    .to_string();
                let provider_name =
                    get_non_empty_str(req, &["providerName", "provider_name", "provider"])
                        .map(str::to_string);
                let endpoint =
                    get_non_empty_str(req, &["endpoint", "baseUrl", "base_url"])
                        .map(str::to_string);
                let input_tokens = get_u64(req, &["inputTokens", "input_tokens"]).unwrap_or(0);
                let output_tokens = get_u64(req, &["outputTokens", "output_tokens"]).unwrap_or(0);
                let cached_tokens = get_u64(req, &["cachedTokens", "cached_tokens"]).unwrap_or(0);
                let cached_tokens_available =
                    get_bool(req, &["cachedTokensAvailable", "cached_tokens_available"])
                        .unwrap_or(get_u64(req, &["cachedTokens", "cached_tokens"]).is_some());
                let cache_write_tokens =
                    get_u64(req, &["cacheWriteTokens", "cache_write_tokens"]).unwrap_or(0);
                let total_tokens = get_u64(req, &["totalTokens", "total_tokens"])
                    .unwrap_or_else(|| input_tokens.saturating_add(output_tokens));
                let is_subagent =
                    get_bool(req, &["isSubagent", "is_subagent"]).unwrap_or(false);
                let failed = get_bool(req, &["failed"]).unwrap_or(false);
                let timestamp = match get_non_empty_str(req, &["timestamp"]) {
                    Some(raw) => DateTime::parse_from_rfc3339(raw)
                        .map(|dt| dt.with_timezone(&Utc))
                        .map_err(|err| format!("Invalid timestamp '{raw}': {err}"))?,
                    None => Utc::now(),
                };

                let record = StoredTokenUsageRecord {
                    id: get_non_empty_str(req, &["id"]).unwrap_or_default().into(),
                    attempt_id: get_non_empty_str(req, &["attemptId","attempt_id"]).map(str::to_owned),
                    request_id: get_non_empty_str(req, &["requestId","request_id"]).map(str::to_owned),
                    workspace_id: get_non_empty_str(req, &["workspaceId","workspace_id"]).map(str::to_owned),
                    assistant_id: get_non_empty_str(req, &["assistantId","assistant_id"]).map(str::to_owned),
                    channel_name: get_non_empty_str(req, &["channelName","channel_name"]).map(str::to_owned),
                    group: get_non_empty_str(req, &["group"]).map(str::to_owned),
                    provider_instance_id: get_non_empty_str(req, &["providerInstanceId", "provider_instance_id"]).map(str::to_owned),
                    engine_kind: get_non_empty_str(req, &["engineKind","engine_kind"]).map(str::to_owned),
                    cache_reported_input_tokens: get_u64(req, &["cacheReportedInputTokens","cache_reported_input_tokens"]),
                    authentication: get_non_empty_str(req, &["authentication"]).map(str::to_owned),
                    protocol: get_non_empty_str(req, &["protocol"]).map(str::to_owned),
                    binding_fingerprint: get_non_empty_str(req, &["bindingFingerprint","binding_fingerprint"]).map(str::to_owned),
                    unknown_usage: get_bool(req, &["unknownUsage", "unknown_usage"]).unwrap_or_else(|| {
                        get_u64(req, &["inputTokens", "input_tokens", "outputTokens", "output_tokens", "totalTokens", "total_tokens"]).is_none()
                    }),
                    response_model: get_non_empty_str(req, &["responseModel","response_model"]).map(str::to_owned),
                    model_config_id,
                    effective_model_name,
                    provider_name,
                    endpoint,
                    session_id,
                    turn_id,
                    timestamp,
                    input_tokens,
                    output_tokens,
                    cached_tokens,
                    cached_tokens_available,
                    cache_write_tokens,
                    total_tokens,
                    is_subagent,
                    failed,
                };
                let saved = store.record_token_usage(record, &events).await?;
                serialize_json(saved, "recorded token usage")
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("get_session_token_usage", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?;
                let include_subagent =
                    get_bool(req, &["includeSubagent", "include_subagent"]).unwrap_or(true);

                let stats = store.get_token_usage_statistics(&serde_json::json!({
                    "timeRange": "all", "sessionId": session_id, "includeSubagent": include_subagent
                })).await?;
                Ok(serde_json::json!({
                    "sessionId": session_id,
                    "totalRequests": stats.total_requests,
                    "totalInputTokens": stats.total_input_tokens,
                    "totalOutputTokens": stats.total_output_tokens,
                    "totalCachedTokens": stats.total_cached_tokens,
                    "totalCacheWriteTokens": stats.total_cache_write_tokens,
                    "totalTokens": stats.total_tokens,
                    "cacheHitRate": stats.cache_hit_rate,
                    "byModel": stats.by_model,
                }))
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("reset_token_usage", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"]).map(str::to_string);
                let (removed, remaining) = store.reset_usage(session_id.clone()).await?;
                events.emit(
                    "token_usage://reset",
                    serde_json::json!({
                        "sessionId": session_id,
                        "removedRecords": removed,
                        "remainingRecords": remaining,
                    }),
                );
                Ok(serde_json::json!({
                    "removedRecords": removed,
                    "remainingRecords": remaining,
                }))
            }
        });
    }
}

// ---------------------------------------------------------------------------
// Unit Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    mod rollback_tests {
        include!("ai_tools/rollback_tests.rs");
    }

    static TEST_DIR_SEQ: AtomicUsize = AtomicUsize::new(0);

    struct TempTestDir {
        path: PathBuf,
    }

    impl TempTestDir {
        fn new(label: &str) -> Self {
            let seq = TEST_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "flint-daemon-rpc-aitools-{label}-{}-{seq}",
                std::process::id()
            ));
            let _ = fs::remove_dir_all(&path);
            fs::create_dir_all(&path).expect("create temp test dir");
            Self { path }
        }
    }

    impl Drop for TempTestDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.path);
        }
    }

    struct TestHarness {
        dir: TempTestDir,
        config_store: Arc<ConfigStore>,
        router: DaemonRouter,
        events: DaemonEventBus,
    }

    fn setup_router(label: &str) -> TestHarness {
        let dir = TempTestDir::new(label);
        let config_store = Arc::new(ConfigStore::new(dir.path.join("config").join("app.json")));
        let store = Arc::new(AiToolsStore::new(dir.path.join("data"), Arc::clone(&config_store)));
        let mut router = DaemonRouter::new();
        register_ai_tools_commands(&mut router, store);
        let events = DaemonEventBus::new(64);
        TestHarness {
            dir,
            config_store,
            router,
            events,
        }
    }

    fn run_git_sync(dir: &Path, args: &[&str]) {
        let mut cmd = std::process::Command::new("git");
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            cmd.creation_flags(0x0800_0000);
        }
        let out = cmd
            .current_dir(dir)
            .args(args)
            .env("GIT_TERMINAL_PROMPT", "0")
            .output()
            .expect("git must be installed for worktree tests");
        assert!(
            out.status.success(),
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
    }

    #[tokio::test]
    async fn model_pool_crud_validation_status_and_session_targets() {
        let TestHarness {
            dir: _dir,
            config_store,
            router,
            events,
        } = setup_router("model-pool");
        let mut rx = events.subscribe();

        // Seed configured models in ConfigStore so status resolves budgets & availability.
        config_store
            .set_path(
                "ai.models",
                serde_json::json!([
                    {
                        "id": "model-a",
                        "name": "Claude Sonnet",
                        "provider": "Anthropic",
                        "enabled": true,
                        "context_window": 200000,
                        "input_limit": 160000
                    },
                    {
                        "id": "model-b",
                        "name": "GPT Mini",
                        "provider": "OpenAI",
                        "enabled": false
                    }
                ]),
                &events,
            )
            .await
            .unwrap();
        let _ = rx.recv().await; // consume seed config://changed

        // Create pool with empty id -> host allocates stable `model-pool-xxxxxx`.
        let create_resp = router
            .dispatch(
                "save_model_pool",
                serde_json::json!({
                    "request": {
                        "pool": {
                            "id": "",
                            "name": "Primary Pool",
                            "strategy": "ordered",
                            "member_model_ids": ["model-a", "model-b", "model-missing"]
                        }
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(create_resp.error.is_none(), "{:?}", create_resp.error);
        let doc = create_resp.result.unwrap();
        assert_eq!(doc["version"], 1);
        let pool_id = doc["pools"][0]["id"].as_str().unwrap().to_string();
        assert!(pool_id.starts_with("model-pool-"));

        // Verify both config://changed and model_pool://changed events were emitted.
        let mut saw_cfg = false;
        let mut saw_pool = false;
        for _ in 0..2 {
            let evt = rx.recv().await.unwrap();
            if evt.event == "config://changed" && evt.payload["path"] == "ai.model_pools" {
                saw_cfg = true;
            }
            if evt.event == "model_pool://changed" && evt.payload["poolId"] == pool_id {
                saw_pool = true;
            }
        }
        assert!(saw_cfg && saw_pool);

        // Status reflects available / disabled / missing + context budget.
        let status_resp = router
            .dispatch(
                "get_model_pool_status",
                serde_json::json!({ "request": { "poolId": pool_id } }),
                events.clone(),
            )
            .await;
        let statuses = status_resp.result.unwrap();
        assert_eq!(statuses[0]["status"], "available");
        assert_eq!(statuses[0]["contextBudget"]["contextWindow"], 200000);
        assert_eq!(statuses[1]["status"], "disabled");
        assert_eq!(statuses[2]["status"], "missing");

        // Retry member succeeds and emits model_pool://status_changed.
        let retry_resp = router
            .dispatch(
                "retry_model_pool_member",
                serde_json::json!({ "request": { "modelId": "model-a" } }),
                events.clone(),
            )
            .await;
        assert!(retry_resp.error.is_none());

        // Set default selection & session target.
        let default_resp = router
            .dispatch(
                "set_default_model_pool",
                serde_json::json!({ "poolId": pool_id }),
                events.clone(),
            )
            .await;
        assert_eq!(default_resp.result.unwrap()["kind"], "pool");

        let target_resp = router
            .dispatch(
                "update_session_model_target",
                serde_json::json!({
                    "request": {
                        "sessionId": "sess-1",
                        "selection": { "kind": "pool", "pool_id": pool_id }
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(target_resp.error.is_none());
        let target = target_resp.result.unwrap();
        assert_eq!(target["binding"]["modelId"], "model-a");

        // Validation rejects reserved aliases & duplicate members.
        let bad_resp = router
            .dispatch(
                "save_model_pool",
                serde_json::json!({
                    "request": {
                        "pool": {
                            "id": "",
                            "name": "Bad Pool",
                            "strategy": "ordered",
                            "member_model_ids": ["primary"]
                        }
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(bad_resp.error.is_some());

        // Delete pool and verify update of deleted pool fails.
        let del_resp = router
            .dispatch(
                "delete_model_pool",
                serde_json::json!({ "request": { "poolId": pool_id } }),
                events.clone(),
            )
            .await;
        assert_eq!(del_resp.result.unwrap()["pools"].as_array().unwrap().len(), 0);

        let update_deleted = router
            .dispatch(
                "save_model_pool",
                serde_json::json!({
                    "request": {
                        "pool": {
                            "id": pool_id,
                            "name": "Ghost",
                            "strategy": "balanced",
                            "member_model_ids": []
                        }
                    }
                }),
                events,
            )
            .await;
        assert!(update_deleted.error.is_some());
    }

    #[tokio::test]
    async fn diff_compute_unified_patch_apply_reverse_and_save_merged() {
        let TestHarness {
            dir,
            router,
            events,
            ..
        } = setup_router("diff");

        let old_text = "alpha\nbeta\ngamma\ndelta\nepsilon\n";
        let new_text = "alpha\nBETA\ngamma\ndelta\nzeta\nepsilon\n";

        let diff_resp = router
            .dispatch(
                "compute_diff",
                serde_json::json!({
                    "request": {
                        "oldContent": old_text,
                        "newContent": new_text,
                        "options": { "context_lines": 1 }
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(diff_resp.error.is_none());
        let diff_val = diff_resp.result.unwrap();
        let diff: DiffResult = serde_json::from_value(diff_val).unwrap();
        assert_eq!(diff.additions, 2);
        assert_eq!(diff.deletions, 1);
        assert_eq!(diff.changes, 3);
        assert!(!diff.hunks.is_empty());

        let patch = format_unified_patch(&diff);

        // Apply patch forward -> exact match with new_text.
        let apply_resp = router
            .dispatch(
                "apply_patch",
                serde_json::json!({
                    "request": {
                        "content": old_text,
                        "patch": patch
                    }
                }),
                events.clone(),
            )
            .await;
        assert_eq!(apply_resp.result, Some(Value::String(new_text.to_string())));

        // Revert patch -> exact match with old_text.
        let revert_resp = router
            .dispatch(
                "apply_patch",
                serde_json::json!({
                    "request": {
                        "content": new_text,
                        "patch": patch,
                        "reverse": true
                    }
                }),
                events.clone(),
            )
            .await;
        assert_eq!(revert_resp.result, Some(Value::String(old_text.to_string())));

        // Ignore whitespace option treats spacing-only changes as equal.
        let ws_resp = router
            .dispatch(
                "compute_diff",
                serde_json::json!({
                    "request": {
                        "oldContent": "let   x = 1;\n",
                        "newContent": "let x = 1;\n",
                        "options": { "ignore_whitespace": true }
                    }
                }),
                events.clone(),
            )
            .await;
        assert_eq!(ws_resp.result.unwrap()["changes"], 0);

        // Save merged diff content atomically to nested path.
        let out_file = dir.path.join("merged").join("result.txt");
        let save_resp = router
            .dispatch(
                "save_merged_diff_content",
                serde_json::json!({
                    "request": {
                        "filePath": out_file.to_string_lossy(),
                        "content": new_text
                    }
                }),
                events,
            )
            .await;
        assert!(save_resp.error.is_none());
        assert_eq!(fs::read_to_string(&out_file).unwrap(), new_text);
    }

    #[tokio::test]
    async fn snapshot_create_diff_accept_reject_rollback_and_storage_cleanup() {
        let TestHarness {
            dir,
            router,
            events,
            ..
        } = rollback_tests::setup_rollback_router("snapshots");
        let ws_dir = dir.path.join("workspace");
        fs::create_dir_all(&ws_dir).unwrap();
        let file_a = ws_dir.join("hello.rs");
        fs::write(&file_a, "fn main() {\n    println!(\"v1\");\n}\n").unwrap();

        let ws_id = "ws-snap-1";
        let ws_path = ws_dir.to_string_lossy().into_owned();

        rollback_tests::save_rollback_turns(
            &router, &events,
            &serde_json::json!({"workspaceId": ws_id, "workspacePath": ws_path, "sessionId":"s1"}),
            &[(0, "first-turn"), (1, "second-turn")],
        ).await;

        // Turn 0 edit on hello.rs
        let snap1 = router
            .dispatch(
                "create_file_snapshot",
                serde_json::json!({
                    "request": {
                        "workspaceId": ws_id,
                        "workspacePath": ws_path,
                        "sessionId": "s1",
                        "turnIndex": 0,
                        "filePath": "hello.rs",
                        "toolName": "Edit",
                        "afterContent": "fn main() {\n    println!(\"v2\");\n}\n",
                        "applyToDisk": true
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(snap1.error.is_none(), "{:?}", snap1.error);
        let op1_id = snap1.result.unwrap()["operationId"].as_str().unwrap().to_string();
        assert!(fs::read_to_string(&file_a).unwrap().contains("v2"));

        // Turn 1 creation of new file extra.txt
        let snap2 = router
            .dispatch(
                "create_file_snapshot",
                serde_json::json!({
                    "request": {
                        "workspaceId": ws_id,
                        "workspacePath": ws_path,
                        "sessionId": "s1",
                        "turnIndex": 1,
                        "filePath": "extra.txt",
                        "toolName": "Write",
                        "afterContent": "new file\n",
                        "applyToDisk": true
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(snap2.error.is_none());
        assert!(ws_dir.join("extra.txt").exists());

        // Inspect operation diff & session stats.
        let op_diff = router
            .dispatch(
                "get_operation_diff",
                serde_json::json!({
                    "request": {
                        "workspaceId": ws_id,
                        "workspacePath": ws_path,
                        "sessionId": "s1",
                        "filePath": "hello.rs",
                        "operationId": op1_id
                    }
                }),
                events.clone(),
            )
            .await;
        let diff_json = op_diff.result.unwrap();
        assert!(diff_json["originalContent"].as_str().unwrap().contains("v1"));
        assert!(diff_json["modifiedContent"].as_str().unwrap().contains("v2"));

        let stats = router
            .dispatch(
                "get_session_stats",
                serde_json::json!({
                    "request": { "workspaceId": ws_id, "session_id": "s1" }
                }),
                events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(stats["total_files"], 2);
        assert_eq!(stats["total_turns"], 2);
        assert_eq!(stats["total_changes"], 2);

        // Rollback to turn 1 removes extra.txt while preserving hello.rs turn 0 edit.
        let rb_turn = router
            .dispatch(
                "rollback_session_to_turn",
                serde_json::json!({
                    "request": {
                        "workspaceId": ws_id,
                        "workspacePath": ws_path,
                        "sessionId": "s1",
                        "targetTurnId": "second-turn",
                        "expectedStorageTurnIndex": 1
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(rb_turn.error.is_none());
        assert!(!ws_dir.join("extra.txt").exists());
        assert!(fs::read_to_string(&file_a).unwrap().contains("v2"));

        // Full session rollback restores hello.rs back to v1.
        let rb_all = router
            .dispatch(
                "rollback_session",
                serde_json::json!({
                    "request": {
                        "workspaceId": ws_id,
                        "workspacePath": ws_path,
                        "sessionId": "s1",
                        "deleteSession": false
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(rb_all.error.is_none());
        assert!(fs::read_to_string(&file_a).unwrap().contains("v1"));

        // Inspect storage overview & clean session.
        let overview = router
            .dispatch(
                "inspect_snapshot_storage",
                serde_json::json!({ "request": { "period": "all" } }),
                events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(overview["workspaces"].as_array().unwrap().len(), 1);
        let candidates = overview["workspaces"][0]["candidates"].clone();

        let cleaned = router
            .dispatch(
                "clean_snapshot_storage",
                serde_json::json!({
                    "request": {
                        "workspaceId": ws_id,
                        "period": "all",
                        "candidates": candidates
                    }
                }),
                events,
            )
            .await
            .result
            .unwrap();
        assert_eq!(cleaned["removedSessions"], 1);
    }

    #[tokio::test]
    async fn git_isolation_uses_the_live_checkout_and_branch() {
        let TestHarness {
            dir,
            router,
            events,
            ..
        } = setup_router("git-isolation");
        let check = |req| {
            router.dispatch(
                "check_git_isolation",
                serde_json::json!({"request":req}),
                events.clone(),
            )
        };
        let repo = dir.path.join("repo");
        let linked = dir.path.join("linked checkout");
        fs::create_dir(&repo).unwrap();
        let request = |path: &Path| serde_json::json!({ "workspacePath": path });
        assert_eq!(
            check(Value::Null).await.result.unwrap()["git_isolated"],
            false
        );
        assert_eq!(
            check(request(&repo)).await.result.unwrap()["git_isolated"],
            false
        );

        run_git_sync(&repo, &["init"]);
        run_git_sync(
            &repo,
            &[
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.invalid",
                "-c",
                "commit.gpgsign=false",
                "commit",
                "--allow-empty",
                "-m",
                "initial",
            ],
        );
        assert_eq!(
            check(request(&repo)).await.result.unwrap()["git_isolated"],
            false
        );
        run_git_sync(
            &repo,
            &[
                "worktree",
                "add",
                "-b",
                "dedicated",
                linked.to_str().unwrap(),
            ],
        );
        let report = check(request(&linked)).await.result.unwrap();
        assert_eq!(report["git_isolated"], true);
        assert_eq!(report["branch"], "dedicated");

        let other = dir.path.join("forced");
        run_git_sync(
            &repo,
            &[
                "worktree",
                "add",
                "--force",
                other.to_str().unwrap(),
                "dedicated",
            ],
        );
        let shared = check(request(&linked)).await.result.unwrap();
        assert_eq!(shared["git_isolated"], false);
        assert!(shared["message"]
            .as_str()
            .unwrap()
            .contains("multiple worktrees"));
        run_git_sync(&linked, &["checkout", "--detach"]);
        let detached = check(request(&linked)).await.result.unwrap();
        assert_eq!(detached["git_isolated"], true);
        assert!(detached["branch"].is_null());

        let catalog = crate::config::FlintStorageRoots::from_user_root(dir.path.join("data"))
            .workspace_data_file();
        atomic_write_json(&catalog, &serde_json::json!({"workspaces": {
            "local": {"id":"local","name":"Linked","rootPath":linked,"openedAt":"","lastAccessed":""},
            "remote": {"id":"remote","name":"Remote","rootPath":linked,"workspaceKind":"remote","openedAt":"","lastAccessed":""}
        }})).unwrap();
        assert_eq!(
            check(serde_json::json!({"workspaceId":"local"}))
                .await
                .result
                .unwrap()["git_isolated"],
            true
        );
        assert_eq!(
            check(serde_json::json!({"workspaceId":"remote","workspacePath":linked}))
                .await
                .result
                .unwrap()["git_isolated"],
            false
        );
    }

    #[tokio::test]
    async fn worktree_lifecycle_status_create_branch_promote_bind_prune_and_remove() {
        let TestHarness {
            dir,
            router,
            events,
            ..
        } = setup_router("worktree");
        let plain_dir = dir.path.join("plain");
        fs::create_dir_all(&plain_dir).unwrap();

        // Plain non-git directory degrades gracefully in worktree_status.
        let plain_status = router
            .dispatch(
                "worktree_status",
                serde_json::json!({
                    "request": { "projectWorkspacePath": plain_dir.to_string_lossy() }
                }),
                events.clone(),
            )
            .await;
        assert!(plain_status.error.is_none());
        assert_eq!(plain_status.result.unwrap()["isGitRepository"], false);

        // Initialize a real temporary git repo with an initial commit.
        let repo_dir = dir.path.join("repo");
        fs::create_dir_all(&repo_dir).unwrap();
        run_git_sync(&repo_dir, &["init"]);
        run_git_sync(&repo_dir, &["config", "user.name", "Flint Test"]);
        run_git_sync(&repo_dir, &["config", "user.email", "flint@example.com"]);
        run_git_sync(&repo_dir, &["config", "commit.gpgsign", "false"]);
        fs::write(repo_dir.join("README.md"), "# Flint\n").unwrap();
        run_git_sync(&repo_dir, &["add", "README.md"]);
        run_git_sync(&repo_dir, &["commit", "-m", "init"]);

        let repo_str = repo_dir.to_string_lossy().into_owned();

        // Create managed worktree with task slug (idempotent on requestId).
        let create_resp = router
            .dispatch(
                "worktree_create",
                serde_json::json!({
                    "request": {
                        "requestId": "req-1",
                        "projectWorkspaceId": "proj-1",
                        "projectWorkspacePath": repo_str,
                        "taskSlug": "Fix Login Flow"
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(create_resp.error.is_none(), "{:?}", create_resp.error);
        let created = create_resp.result.unwrap();
        assert_eq!(created["created"], true);
        let wt_id = created["worktree"]["worktreeId"].as_str().unwrap().to_string();
        let wt_path = created["worktree"]["path"].as_str().unwrap().to_string();
        assert_eq!(created["worktree"]["branch"], "flint/fix-login-flow");
        assert!(Path::new(&wt_path).join("README.md").exists());

        // Idempotent retry returns created=false with same worktreeId.
        let replay = router
            .dispatch(
                "worktree_create",
                serde_json::json!({
                    "request": {
                        "requestId": "req-1",
                        "projectWorkspacePath": repo_str
                    }
                }),
                events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(replay["created"], false);
        assert_eq!(replay["worktree"]["worktreeId"], wt_id);

        // Status inside the managed worktree reports isIsolated = true.
        let iso_status = router
            .dispatch(
                "worktree_status",
                serde_json::json!({ "projectWorkspacePath": wt_path }),
                events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(iso_status["isGitRepository"], true);
        assert_eq!(iso_status["isIsolated"], true);

        // Create a new branch inside the worktree and promote it to permanent.
        let br_resp = router
            .dispatch(
                "worktree_create_branch",
                serde_json::json!({
                    "request": {
                        "requestId": "req-br",
                        "projectWorkspacePath": repo_str,
                        "worktreeId": wt_id,
                        "branch": "feature/custom"
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(br_resp.error.is_none(), "{:?}", br_resp.error);
        assert_eq!(br_resp.result.unwrap()["worktree"]["branch"], "feature/custom");

        let prom_resp = router
            .dispatch(
                "worktree_promote",
                serde_json::json!({
                    "request": {
                        "requestId": "req-prom",
                        "projectWorkspacePath": repo_str,
                        "worktreeId": wt_id
                    }
                }),
                events.clone(),
            )
            .await;
        assert_eq!(prom_resp.result.unwrap()["worktree"]["lifecycle"], "permanent");

        // Bind & unbind a session to its own isolated worktree.
        let bind_on = router
            .dispatch(
                "worktree_bind_session",
                serde_json::json!({
                    "request": {
                        "requestId": "req-bind-1",
                        "sessionId": "sess-wt",
                        "enabled": true,
                        "projectWorkspacePath": repo_str
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(bind_on.error.is_none(), "{:?}", bind_on.error);
        assert_eq!(
            bind_on.result.unwrap()["executionTarget"]["kind"],
            "managedWorktree"
        );

        let bind_off = router
            .dispatch(
                "worktree_bind_session",
                serde_json::json!({
                    "request": {
                        "requestId": "req-bind-2",
                        "sessionId": "sess-wt",
                        "enabled": false,
                        "projectWorkspacePath": repo_str
                    }
                }),
                events.clone(),
            )
            .await;
        assert_eq!(bind_off.result.unwrap()["executionTarget"]["kind"], "local");

        // Dirty worktree refuses non-forced removal, succeeds with force=true.
        fs::write(Path::new(&wt_path).join("dirty.txt"), "uncommitted").unwrap();
        let blocked = router
            .dispatch(
                "worktree_remove",
                serde_json::json!({
                    "request": {
                        "requestId": "req-rm-1",
                        "projectWorkspacePath": repo_str,
                        "worktreeId": wt_id,
                        "force": false
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(blocked.error.is_some());
        assert!(blocked.error.unwrap().message.contains("dirty_worktree"));

        let removed = router
            .dispatch(
                "worktree_remove",
                serde_json::json!({
                    "request": {
                        "requestId": "req-rm-2",
                        "projectWorkspacePath": repo_str,
                        "worktreeId": wt_id,
                        "force": true
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(removed.error.is_none(), "{:?}", removed.error);
        assert_eq!(removed.result.unwrap()["removed"], true);

        // Prune runs cleanly.
        let pruned = router
            .dispatch(
                "worktree_prune",
                serde_json::json!({ "request": { "projectWorkspacePath": repo_str } }),
                events,
            )
            .await;
        assert!(pruned.error.is_none());
        assert_eq!(pruned.result.unwrap()["pruned"], true);
    }

    #[tokio::test]
    async fn token_usage_record_statistics_filtering_session_summary_and_reset() {
        let TestHarness {
            dir: _dir,
            config_store,
            router,
            events,
        } = setup_router("token-usage");

        config_store
            .set_path(
                "ai.models",
                serde_json::json!([
                    {
                        "id": "cfg-claude",
                        "name": "Claude 4",
                        "provider": "Anthropic",
                        "base_url": "https://api.anthropic.com"
                    }
                ]),
                &events,
            )
            .await
            .unwrap();

        let rec1 = router
            .dispatch(
                "record_token_usage",
                serde_json::json!({
                    "request": {
                        "modelConfigId": "cfg-claude",
                        "effectiveModelName": "claude-sonnet",
                        "sessionId": "s-alpha",
                        "turnId": "t-1",
                        "inputTokens": 1000,
                        "outputTokens": 250,
                        "cachedTokens": 500,
                        "cachedTokensAvailable": true,
                        "cacheWriteTokens": 100
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(rec1.error.is_none());

        let rec2 = router
            .dispatch(
                "record_token_usage",
                serde_json::json!({
                    "request": {
                        "modelConfigId": "cfg-sub",
                        "effectiveModelName": "gpt-mini",
                        "providerName": "OpenAI",
                        "sessionId": "s-beta",
                        "inputTokens": 400,
                        "outputTokens": 100,
                        "isSubagent": true
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(rec2.error.is_none());

        // Default query excludes subagent records.
        let stats_no_sub = router
            .dispatch(
                "get_token_usage_statistics",
                serde_json::json!({
                    "request": {
                        "timeRange": "all",
                        "granularity": "hour",
                        "includeSubagent": false
                    }
                }),
                events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(stats_no_sub["totalRequests"], 1);
        assert_eq!(stats_no_sub["totalTokens"], 1250);
        assert_eq!(stats_no_sub["totalCachedTokens"], 500);
        assert_eq!(stats_no_sub["totalCacheWriteTokens"], 100);
        assert_eq!(stats_no_sub["byModel"][0]["name"], "Claude 4");
        assert_eq!(stats_no_sub["byModel"][0]["attributionStatus"], "resolved");
        assert_eq!(stats_no_sub["byGroup"][0]["name"], "Anthropic");
        assert_eq!(stats_no_sub["trend"].as_array().unwrap().len(), 1);

        // Including subagent + filtering by provider "openai" returns only rec2.
        let stats_openai = router
            .dispatch(
                "get_token_usage_statistics",
                serde_json::json!({
                    "request": {
                        "timeRange": "all",
                        "granularity": "day",
                        "includeSubagent": true,
                        "filterKind": "provider",
                        "filterQuery": "OpenAI"
                    }
                }),
                events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(stats_openai["totalRequests"], 1);
        assert_eq!(stats_openai["totalTokens"], 500);

        // Session summary for s-alpha.
        let sess_summary = router
            .dispatch(
                "get_session_token_usage",
                serde_json::json!({ "request": { "sessionId": "s-alpha" } }),
                events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(sess_summary["totalTokens"], 1250);
        assert_eq!(sess_summary["cacheHitRate"], 0.5);

        // Reset single session then global reset.
        let reset_one = router
            .dispatch(
                "reset_token_usage",
                serde_json::json!({ "request": { "sessionId": "s-alpha" } }),
                events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(reset_one["removedRecords"], 1);
        assert_eq!(reset_one["remainingRecords"], 1);

        let reset_all = router
            .dispatch("reset_token_usage", serde_json::json!({}), events)
            .await
            .result
            .unwrap();
        assert_eq!(reset_all["removedRecords"], 1);
        assert_eq!(reset_all["remainingRecords"], 0);
    }

    #[test]
    fn registered_ai_tools_commands_have_zero_overlap_with_git_pack() {
        let TestHarness {
            dir: _dir,
            router: ai_router,
            ..
        } = setup_router("overlap-check");
        let ai_cmds: HashSet<String> = ai_router.registered_commands().into_iter().collect();

        let mut git_router = DaemonRouter::new();
        crate::git::register_git_commands(&mut git_router);
        let git_cmds: HashSet<String> = git_router.registered_commands().into_iter().collect();

        let overlaps: Vec<&String> = ai_cmds.intersection(&git_cmds).collect();
        assert!(
            overlaps.is_empty(),
            "ai_tools.rs must not collide with git.rs commands: {overlaps:?}"
        );
        assert!(!ai_cmds.contains("git_list_worktrees"));
        assert!(!ai_cmds.contains("git_add_worktree"));
        assert!(!ai_cmds.contains("git_remove_worktree"));
        assert_eq!(ai_cmds.len(), 52);
    }

    #[tokio::test]
    async fn snapshot_accept_reject_files_operations_sessions_and_stats() {
        let TestHarness {
            dir,
            router,
            events,
            ..
        } = setup_router("snap-accept-reject");
        let ws_dir = dir.path.join("ws");
        fs::create_dir_all(&ws_dir).unwrap();
        let f1 = ws_dir.join("a.rs");
        let f2 = ws_dir.join("b.rs");
        let f3 = ws_dir.join("c.rs");
        fs::write(&f1, "a-v0\n").unwrap();
        fs::write(&f2, "b-v0\n").unwrap();
        fs::write(&f3, "c-v0\n").unwrap();

        let ws_id = "ws-ar-1";
        let ws_path = ws_dir.to_string_lossy().into_owned();

        // Create two snapshots in session s-ar-1 and one in s-ar-2.
        let op_a1 = router
            .dispatch(
                "create_file_snapshot",
                serde_json::json!({
                    "request": {
                        "workspaceId": ws_id,
                        "workspacePath": ws_path,
                        "sessionId": "s-ar-1",
                        "turnIndex": 0,
                        "filePath": "a.rs",
                        "afterContent": "a-v1\n",
                        "applyToDisk": true
                    }
                }),
                events.clone(),
            )
            .await
            .result
            .unwrap()["operationId"]
            .as_str()
            .unwrap()
            .to_string();

        let op_b1 = router
            .dispatch(
                "create_file_snapshot",
                serde_json::json!({
                    "request": {
                        "workspaceId": ws_id,
                        "workspacePath": ws_path,
                        "sessionId": "s-ar-1",
                        "turnIndex": 0,
                        "filePath": "b.rs",
                        "afterContent": "b-v1\n",
                        "applyToDisk": true
                    }
                }),
                events.clone(),
            )
            .await
            .result
            .unwrap()["operationId"]
            .as_str()
            .unwrap()
            .to_string();

        let _op_c1 = router
            .dispatch(
                "create_file_snapshot",
                serde_json::json!({
                    "request": {
                        "workspaceId": ws_id,
                        "workspacePath": ws_path,
                        "sessionId": "s-ar-1",
                        "turnIndex": 1,
                        "filePath": "c.rs",
                        "afterContent": "c-v1\n",
                        "applyToDisk": true
                    }
                }),
                events.clone(),
            )
            .await;

        let _op_s2 = router
            .dispatch(
                "create_file_snapshot",
                serde_json::json!({
                    "request": {
                        "workspaceId": ws_id,
                        "workspacePath": ws_path,
                        "sessionId": "s-ar-2",
                        "turnIndex": 0,
                        "filePath": "a.rs",
                        "afterContent": "a-s2\n",
                        "applyToDisk": false
                    }
                }),
                events.clone(),
            )
            .await;

        // `get_session_files` returns all three modified files for s-ar-1.
        let files: Vec<String> = serde_json::from_value(
            router
                .dispatch(
                    "get_session_files",
                    serde_json::json!({
                        "request": { "workspaceId": ws_id, "sessionId": "s-ar-1" }
                    }),
                    events.clone(),
                )
                .await
                .result
                .unwrap(),
        )
        .unwrap();
        assert_eq!(files, vec!["a.rs", "b.rs", "c.rs"]);

        // `get_snapshot_system_stats` reports 2 sessions and 4 operations.
        let sys_stats = router
            .dispatch(
                "get_snapshot_system_stats",
                serde_json::json!({ "request": { "workspaceId": ws_id } }),
                events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(sys_stats["git_isolated"], false, "a plain folder is not a linked checkout");
        assert_eq!(sys_stats["total_sessions"], 2);
        assert_eq!(sys_stats["total_operations"], 4);

        // `accept_operation` clears a.rs operations while keeping disk content a-v1.
        let acc_op = router
            .dispatch(
                "accept_operation",
                serde_json::json!({
                    "request": {
                        "workspaceId": ws_id,
                        "sessionId": "s-ar-1",
                        "operationId": op_a1
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(acc_op.error.is_none());
        assert_eq!(fs::read_to_string(&f1).unwrap(), "a-v1\n");

        // `reject_operation` restores b.rs back to b-v0.
        let rej_op = router
            .dispatch(
                "reject_operation",
                serde_json::json!({
                    "request": {
                        "workspaceId": ws_id,
                        "workspacePath": ws_path,
                        "sessionId": "s-ar-1",
                        "operationId": op_b1
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(rej_op.error.is_none());
        assert_eq!(fs::read_to_string(&f2).unwrap(), "b-v0\n");

        // `accept_file` on c.rs, then create another op on c.rs and `reject_file`.
        let acc_file = router
            .dispatch(
                "accept_file",
                serde_json::json!({
                    "request": {
                        "workspaceId": ws_id,
                        "sessionId": "s-ar-1",
                        "filePath": "c.rs"
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(acc_file.error.is_none());
        assert_eq!(fs::read_to_string(&f3).unwrap(), "c-v1\n");

        let _c_next = router
            .dispatch(
                "create_file_snapshot",
                serde_json::json!({
                    "request": {
                        "workspaceId": ws_id,
                        "workspacePath": ws_path,
                        "sessionId": "s-ar-1",
                        "turnIndex": 2,
                        "filePath": "c.rs",
                        "afterContent": "c-v2\n",
                        "applyToDisk": true
                    }
                }),
                events.clone(),
            )
            .await;
        assert_eq!(fs::read_to_string(&f3).unwrap(), "c-v2\n");

        let rej_file = router
            .dispatch(
                "reject_file",
                serde_json::json!({
                    "request": {
                        "workspaceId": ws_id,
                        "workspacePath": ws_path,
                        "sessionId": "s-ar-1",
                        "filePath": "c.rs"
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(rej_file.error.is_none());
        assert_eq!(fs::read_to_string(&f3).unwrap(), "c-v1\n");

        // `accept_session` accepts all remaining operations in s-ar-2.
        let acc_sess = router
            .dispatch(
                "accept_session",
                serde_json::json!({
                    "request": { "workspaceId": ws_id, "sessionId": "s-ar-2" }
                }),
                events.clone(),
            )
            .await;
        assert!(acc_sess.error.is_none());
        let files_s2: Vec<String> = serde_json::from_value(
            router
                .dispatch(
                    "get_session_files",
                    serde_json::json!({
                        "request": { "workspaceId": ws_id, "sessionId": "s-ar-2" }
                    }),
                    events.clone(),
                )
                .await
                .result
                .unwrap(),
        )
        .unwrap();
        assert!(files_s2.is_empty());

        // `delete_snapshot_session` removes s-ar-1 cleanly.
        let del_sess = router
            .dispatch(
                "delete_snapshot_session",
                serde_json::json!({
                    "request": { "workspaceId": ws_id, "sessionId": "s-ar-1" }
                }),
                events,
            )
            .await;
        assert!(del_sess.error.is_none());
        assert_eq!(del_sess.result.unwrap()["removed"], true);
    }

    #[tokio::test]
    async fn worktree_list_and_recreate_recover_missing_checkout() {
        let TestHarness {
            dir,
            router,
            events,
            ..
        } = setup_router("wt-list-recreate");
        let repo_dir = dir.path.join("repo");
        fs::create_dir_all(&repo_dir).unwrap();
        run_git_sync(&repo_dir, &["init"]);
        run_git_sync(&repo_dir, &["config", "user.name", "Flint Test"]);
        run_git_sync(&repo_dir, &["config", "user.email", "flint@example.com"]);
        run_git_sync(&repo_dir, &["config", "commit.gpgsign", "false"]);
        fs::write(repo_dir.join("README.md"), "# Flint\n").unwrap();
        run_git_sync(&repo_dir, &["add", "README.md"]);
        run_git_sync(&repo_dir, &["commit", "-m", "init"]);

        let repo_str = repo_dir.to_string_lossy().into_owned();
        let created = router
            .dispatch(
                "worktree_create",
                serde_json::json!({
                    "request": {
                        "projectWorkspacePath": repo_str,
                        "taskSlug": "recreate-me"
                    }
                }),
                events.clone(),
            )
            .await
            .result
            .unwrap();
        let wt_id = created["worktree"]["worktreeId"].as_str().unwrap().to_string();
        let wt_path = created["worktree"]["path"].as_str().unwrap().to_string();

        // `worktree_list` includes both main and managed worktrees.
        let listed: Vec<Value> = serde_json::from_value(
            router
                .dispatch(
                    "worktree_list",
                    serde_json::json!({ "request": { "projectWorkspacePath": repo_str } }),
                    events.clone(),
                )
                .await
                .result
                .unwrap(),
        )
        .unwrap();
        assert_eq!(listed.len(), 2);
        assert!(listed.iter().any(|w| w["worktreeId"] == wt_id && w["missing"] == false));

        // Manually delete checkout directory so worktree becomes missing, then `worktree_recreate`.
        fs::remove_dir_all(&wt_path).unwrap();
        assert!(!Path::new(&wt_path).exists());

        let recreated = router
            .dispatch(
                "worktree_recreate",
                serde_json::json!({
                    "request": {
                        "projectWorkspacePath": repo_str,
                        "worktreeId": wt_id
                    }
                }),
                events,
            )
            .await;
        assert!(recreated.error.is_none(), "{:?}", recreated.error);
        let rec_val = recreated.result.unwrap();
        assert_eq!(rec_val["worktree"]["worktreeId"], wt_id);
        assert_eq!(rec_val["worktree"]["missing"], false);
        assert!(Path::new(&wt_path).join("README.md").exists());
    }

    #[tokio::test]
    async fn record_token_usage_preserves_full_legacy_history_and_writes_daily_page() {
        let dir = TempTestDir::new("token-cap");
        let config_store = Arc::new(ConfigStore::new(dir.path.join("config").join("app.json")));
        let store = Arc::new(AiToolsStore::new(dir.path.join("data"), Arc::clone(&config_store)));
        let mut router = DaemonRouter::new();
        register_ai_tools_commands(&mut router, Arc::clone(&store));
        let events = DaemonEventBus::new(16);

        // An immutable legacy store may already exceed the former rolling cap.
        const FORMER_ROLLING_CAP: usize = 5000;
        let now = Utc::now();
        let rows = (0..FORMER_ROLLING_CAP + 3).map(|idx| serde_json::json!({
            "id":format!("tok-{idx}"), "timestamp":now, "sessionId":"cap-session",
            "inputTokens":10, "outputTokens":5, "totalTokens":15
        })).collect::<Vec<_>>();
        atomic_write_json(&store.base_dir.join("token_usage.json"), &serde_json::json!({"version":1,"records":rows})).unwrap();

        let rec_resp = router
            .dispatch(
                "record_token_usage",
                serde_json::json!({
                    "request": {
                        "id": "tok-latest",
                        "modelConfigId": "m1",
                        "effectiveModelName": "model",
                        "sessionId": "cap-session",
                        "inputTokens": 20,
                        "outputTokens": 10
                    }
                }),
                events,
            )
            .await;
        assert!(rec_resp.error.is_none());
        let stats = store.get_token_usage_statistics(&serde_json::json!({"timeRange":"all"})).await.unwrap();
        assert_eq!(stats.total_requests as usize, FORMER_ROLLING_CAP + 4);
        let page = store.base_dir.join("data/token_usage/daemon-records").join(format!("{}.00000000.json", Utc::now().date_naive()));
        let doc: Value = serde_json::from_slice(&fs::read(page).unwrap()).unwrap();
        assert_eq!(doc["records"].as_array().unwrap().len(), 1);
        assert_eq!(doc["records"][0]["id"], "tok-latest");
    }
    mod token_usage {
        include!("ai_tools/token_usage_tests.rs");
    }

}
