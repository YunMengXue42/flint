//! Cross-platform shell runner with Windows Git Bash priority, `win32job` process-tree
//! termination (Windows) & `setsid`/`killpg` (Unix), environment policy filtering, output
//! archival, and conservative command safety classification for Desktop Smart Approval.

use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};

use tokio::process::Command;
use tokio_util::sync::CancellationToken;

use crate::config::ShellEnvPolicy;
use crate::transcript::truncate_middle;

const CORE_ENV_KEYS: &[&str] = &[
    "HOME",
    "USERPROFILE",
    "LANG",
    "LC_ALL",
    "LC_CTYPE",
    "LOGNAME",
    "PATH",
    "PATHEXT",
    "SHELL",
    "SYSTEMROOT",
    "COMSPEC",
    "TERM",
    "TEMP",
    "TMP",
    "TMPDIR",
    "USER",
    "USERNAME",
    "TZ",
    "FREEHAND_HOME",
    "FREEHAND_SESSION",
    "FLINT_FREEHAND_MCP_CONFIG",
];

const DEFAULT_ENV_EXCLUDES: &[&str] = &["*KEY*", "*SECRET*", "*TOKEN*"];
const MAX_READ_BYTES: u64 = 4_000_000;
const HALF_READ_BYTES: usize = 2_000_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShellFlavor {
    Bash,
    PowerShell,
}

#[derive(Debug, Clone)]
pub struct ResolvedShell {
    pub program: PathBuf,
    pub flavor: ShellFlavor,
    pub label: String,
}

/// Detect the best shell for running model commands.
///
/// On Windows, frontier models have dramatically stronger fluency in `bash` (Git Bash) than
/// Windows PowerShell 5.1, especially for JSON editing, piping, and quoting — so we probe Git Bash
/// first (explicitly skipping the WSL stub `System32\bash.exe`), falling back to `pwsh`/`powershell`.
pub fn detect_shell(override_exe: Option<&str>) -> ResolvedShell {
    if let Some(raw) = override_exe.map(str::trim).filter(|s| !s.is_empty()) {
        let path = PathBuf::from(raw);
        let lower = raw.to_ascii_lowercase();
        if lower.contains("pwsh") || lower.contains("powershell") {
            return ResolvedShell {
                program: path,
                flavor: ShellFlavor::PowerShell,
                label: "PowerShell".to_string(),
            };
        }
        return ResolvedShell {
            program: path,
            flavor: ShellFlavor::Bash,
            label: "bash -lc".to_string(),
        };
    }

    #[cfg(windows)]
    {
        if let Some(git_bash) = find_windows_git_bash() {
            return ResolvedShell {
                program: git_bash,
                flavor: ShellFlavor::Bash,
                label: "Git Bash (bash -lc)".to_string(),
            };
        }
        if let Ok(pwsh) = which::which("pwsh") {
            return ResolvedShell {
                program: pwsh,
                flavor: ShellFlavor::PowerShell,
                label: "PowerShell (pwsh)".to_string(),
            };
        }
        let ps = which::which("powershell").unwrap_or_else(|_| PathBuf::from("powershell.exe"));
        ResolvedShell {
            program: ps,
            flavor: ShellFlavor::PowerShell,
            label: "Windows PowerShell".to_string(),
        }
    }

    #[cfg(not(windows))]
    {
        if let Ok(bash) = which::which("bash") {
            return ResolvedShell {
                program: bash,
                flavor: ShellFlavor::Bash,
                label: "bash -lc".to_string(),
            };
        }
        let sh = which::which("sh").unwrap_or_else(|_| PathBuf::from("/bin/sh"));
        ResolvedShell {
            program: sh,
            flavor: ShellFlavor::Bash,
            label: "sh -lc".to_string(),
        }
    }
}

#[cfg(windows)]
fn find_windows_git_bash() -> Option<PathBuf> {
    let mut candidates = Vec::new();
    for env_var in ["PROGRAMFILES", "PROGRAMFILES(X86)", "LOCALAPPDATA"] {
        if let Ok(base) = std::env::var(env_var) {
            let p = PathBuf::from(&base);
            candidates.push(p.join("Git").join("bin").join("bash.exe"));
            candidates.push(p.join("Git").join("usr").join("bin").join("bash.exe"));
            candidates.push(p.join("Programs").join("Git").join("bin").join("bash.exe"));
        }
    }
    candidates.push(PathBuf::from(r"C:\Program Files\Git\bin\bash.exe"));
    candidates.push(PathBuf::from(r"C:\Program Files\Git\usr\bin\bash.exe"));

    for cand in candidates {
        if cand.is_file() {
            return Some(cand);
        }
    }
    // Check PATH for bash.exe, but skip Windows\System32\bash.exe (WSL launcher stub)
    if let Ok(found) = which::which("bash") {
        let lower = found.to_string_lossy().to_ascii_lowercase();
        if !lower.contains("\\windows\\system32\\") && !lower.contains("\\windowsapps\\") {
            return Some(found);
        }
    }
    None
}

/// Simple case-insensitive `*`/`?` glob matching for environment variable names.
fn glob_match_ci(pattern: &str, text: &str) -> bool {
    let p: Vec<char> = pattern.to_ascii_uppercase().chars().collect();
    let t: Vec<char> = text.to_ascii_uppercase().chars().collect();
    let (mut pi, mut ti) = (0usize, 0usize);
    let (mut star_idx, mut match_idx) = (None::<usize>, 0usize);

    while ti < t.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == t[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star_idx = Some(pi);
            match_idx = ti;
            pi += 1;
        } else if let Some(si) = star_idx {
            pi = si + 1;
            match_idx += 1;
            ti = match_idx;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}

/// Filter subprocess environment according to `ShellEnvPolicy`.
pub fn filter_env(
    base: &HashMap<String, String>,
    policy: Option<&ShellEnvPolicy>,
) -> HashMap<String, String> {
    let Some(policy) = policy else {
        return base.clone();
    };
    let mut out: HashMap<String, String> = match policy.inherit.to_ascii_lowercase().as_str() {
        "none" => HashMap::new(),
        "core" => base
            .iter()
            .filter(|(k, _)| {
                CORE_ENV_KEYS
                    .iter()
                    .any(|allowed| k.eq_ignore_ascii_case(allowed))
            })
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect(),
        _ => base.clone(),
    };

    let mut excludes: Vec<&str> = Vec::new();
    if !policy.ignore_default_excludes {
        excludes.extend_from_slice(DEFAULT_ENV_EXCLUDES);
    }
    for pat in &policy.exclude {
        excludes.push(pat.as_str());
    }
    if !excludes.is_empty() {
        out.retain(|k, _| !excludes.iter().any(|pat| glob_match_ci(pat, k)));
    }
    if !policy.include_only.is_empty() {
        out.retain(|k, _| {
            policy
                .include_only
                .iter()
                .any(|pat| glob_match_ci(pat, k))
        });
    }
    for (k, v) in &policy.set {
        out.insert(k.clone(), v.clone());
    }
    out
}

#[derive(Debug, Clone)]
pub struct ShellRunRequest<'a> {
    pub command: &'a str,
    pub workdir: &'a Path,
    pub outfile: &'a Path,
    pub timeout_s: u64,
    pub max_output_chars: usize,
    pub shell: &'a ResolvedShell,
    pub env: HashMap<String, String>,
    pub cancel: CancellationToken,
}

#[derive(Debug, Clone)]
pub struct ShellRunResult {
    pub exit_code: i32,
    pub killed_by_timeout: bool,
    pub cancelled: bool,
    pub duration_s: f64,
    pub total_chars: usize,
    /// Middle-truncated output + `[exit N, X.Xs]` or `[killed after Ns timeout]` footer.
    pub formatted_output: String,
}

/// Execute a command in `workdir`, streaming combined stdout+stderr to `outfile` with true
/// process-tree termination on timeout or cancellation.
pub async fn run_shell_command(req: ShellRunRequest<'_>) -> std::io::Result<ShellRunResult> {
    if req.cancel.is_cancelled() {
        return Ok(ShellRunResult {
            exit_code: -1,
            killed_by_timeout: false,
            cancelled: true,
            duration_s: 0.0,
            total_chars: 0,
            formatted_output: "[cancelled before execution]".to_string(),
        });
    }
    fs::create_dir_all(req.workdir)?;
    if let Some(parent) = req.outfile.parent() {
        fs::create_dir_all(parent)?;
    }

    let mut header_file = File::create(req.outfile)?;
    writeln!(header_file, "$ {}", req.command)?;
    header_file.flush()?;
    let stdout_file = header_file.try_clone()?;
    let stderr_file = header_file;

    let mut cmd = Command::new(&req.shell.program);
    match req.shell.flavor {
        ShellFlavor::Bash => {
            cmd.arg("-lc").arg(req.command);
        }
        ShellFlavor::PowerShell => {
            #[cfg(windows)]
            cmd.args([
                "-NoProfile",
                "-NonInteractive",
                "-ExecutionPolicy",
                "Bypass",
                "-Command",
                req.command,
            ]);
            #[cfg(not(windows))]
            cmd.args(["-NoProfile", "-NonInteractive", "-Command", req.command]);
        }
    }
    cmd.current_dir(req.workdir)
        .stdin(Stdio::null())
        .stdout(Stdio::from(stdout_file))
        .stderr(Stdio::from(stderr_file))
        .env_clear()
        .envs(&req.env)
        .kill_on_drop(true);

    #[cfg(windows)]
    {
        // A nested Git Bash login otherwise rebuilds PATH from the parent's
        // stale ORIGINAL_PATH and drops this session's MCP shim directory.
        if req.shell.flavor == ShellFlavor::Bash {
            cmd.env_remove("ORIGINAL_PATH");
        }
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        cmd.creation_flags(CREATE_NO_WINDOW);
    }

    #[cfg(unix)]
    {
        // SAFETY: `setsid()` is async-signal-safe and places the child in a fresh process group
        // so `killpg(-pid, SIGKILL)` reliably terminates the entire descendant tree.
        unsafe {
            cmd.pre_exec(|| {
                libc::setsid();
                Ok(())
            });
        }
    }

    let t0 = Instant::now();
    let mut child = cmd.spawn()?;

    // Attach to a Windows Job Object configured with KILL_ON_JOB_CLOSE so timeout/cancel/crash
    // cleanly terminates every descendant process (cargo, python, node, subshells). Also allow
    // breakaway and clear KILL_ON_JOB_CLOSE on normal exit so detached/GUI children (e.g.
    // `start "" file.html`, `Start-Process`, background jobs) survive after bash exits.
    #[cfg(windows)]
    let job_guard = {
        let mut guard: Option<win32job::Job> = None;
        if let Some(raw_handle) = child.raw_handle() {
            if let Ok(job) = win32job::Job::create() {
                let mut info = win32job::ExtendedLimitInfo::new();
                info.limit_kill_on_job_close().limit_breakaway_ok();
                if job.set_extended_limit_info(&info).is_ok()
                    && job.assign_process(raw_handle as isize).is_ok()
                {
                    guard = Some(job);
                }
            }
        }
        guard
    };

    #[cfg(unix)]
    let child_pid = child.id();

    let timeout = Duration::from_secs(req.timeout_s.clamp(1, 86_400));
    let mut killed_by_timeout = false;
    let mut cancelled = false;

    let exit_code: i32 = tokio::select! {
        biased;
        _ = req.cancel.cancelled() => {
            cancelled = true;
            #[cfg(windows)]
            {
                drop(job_guard);
                let _ = child.start_kill();
            }
            #[cfg(unix)]
            {
                kill_unix_process_group(child_pid);
                let _ = child.start_kill();
            }
            let _ = tokio::time::timeout(Duration::from_secs(3), child.wait()).await;
            -1
        }
        res = tokio::time::timeout(timeout, child.wait()) => {
            match res {
                Ok(Ok(status)) => {
                    #[cfg(windows)]
                    if let Some(ref job) = job_guard {
                        let mut info = win32job::ExtendedLimitInfo::new();
                        info.clear_limits();
                        let _ = job.set_extended_limit_info(&info);
                    }
                    status.code().unwrap_or(-1)
                }
                Ok(Err(err)) => return Err(err),
                Err(_) => {
                    killed_by_timeout = true;
                    #[cfg(windows)]
                    {
                        drop(job_guard);
                        let _ = child.start_kill();
                    }
                    #[cfg(unix)]
                    {
                        kill_unix_process_group(child_pid);
                        let _ = child.start_kill();
                    }
                    let _ = tokio::time::timeout(Duration::from_secs(3), child.wait()).await
                        .ok()
                        .and_then(Result::ok);
                    -9
                }
            }
        }
    };

    let duration_s = t0.elapsed().as_secs_f64();
    if cancelled {
        return Ok(ShellRunResult {
            exit_code,
            killed_by_timeout: false,
            cancelled: true,
            duration_s,
            total_chars: 0,
            formatted_output: "[interrupted by the user before this finished]".to_string(),
        });
    }

    let raw_text = read_bounded_output(req.outfile)?;
    let prefix = format!("$ {}\n", req.command);
    let body = raw_text
        .strip_prefix(&prefix)
        .unwrap_or(&raw_text)
        .to_string();
    let total_chars = body.chars().count();
    let outfile_display = req.outfile.to_string_lossy().to_string();
    let shown = truncate_middle(&body, req.max_output_chars, Some(&outfile_display));
    let tail = if killed_by_timeout {
        format!("[killed after {}s timeout]", req.timeout_s)
    } else {
        format!("[exit {exit_code}, {duration_s:.1}s]")
    };
    let formatted_output = if shown.trim().is_empty() {
        tail
    } else {
        format!("{}\n{tail}", shown.trim_end_matches('\n'))
    };

    Ok(ShellRunResult {
        exit_code,
        killed_by_timeout,
        cancelled: false,
        duration_s,
        total_chars,
        formatted_output,
    })
}

#[cfg(unix)]
fn kill_unix_process_group(pid: Option<u32>) {
    if let Some(pid) = pid {
        // SAFETY: sending SIGKILL to our newly created process group (-pid).
        unsafe {
            libc::kill(-(pid as libc::pid_t), libc::SIGKILL);
        }
    }
}

fn read_bounded_output(path: &Path) -> std::io::Result<String> {
    let mut f = File::open(path)?;
    let size = f.metadata()?.len();
    let raw = if size <= MAX_READ_BYTES {
        let mut buf = Vec::with_capacity(size as usize);
        f.read_to_end(&mut buf)?;
        buf
    } else {
        let mut head = vec![0u8; HALF_READ_BYTES];
        f.read_exact(&mut head)?;
        let omitted = size.saturating_sub(MAX_READ_BYTES);
        let note = format!(
            "\n…[{omitted} bytes omitted here; full output: {}]…\n",
            path.display()
        );
        f.seek(SeekFrom::End(-(HALF_READ_BYTES as i64)))?;
        let mut tail = vec![0u8; HALF_READ_BYTES];
        f.read_exact(&mut tail)?;
        let mut combined = Vec::with_capacity(head.len() + note.len() + tail.len());
        combined.extend_from_slice(&head);
        combined.extend_from_slice(note.as_bytes());
        combined.extend_from_slice(&tail);
        combined
    };
    Ok(String::from_utf8_lossy(&raw).into_owned())
}

/// Conservative safety classification for Flint Desktop's `BashPermissionPolicy::Smart`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommandSafety {
    /// Read-only inspection command (no redirects, subshells, or mutations).
    SafeReadOnly,
    /// Requires explicit user approval (or session `AllowOnce` override).
    RequiresApproval,
}

const READONLY_BINARIES: &[&str] = &[
    "ls",
    "dir",
    "pwd",
    "cat",
    "head",
    "tail",
    "wc",
    "stat",
    "file",
    "which",
    "where",
    "type",
    "rg",
    "grep",
    "egrep",
    "fgrep",
    "findstr",
    "tree",
    "uname",
    "whoami",
    "id",
    "date",
    "df",
    "du",
    "realpath",
    "readlink",
    "basename",
    "dirname",
    "nl",
    "sort",
    "uniq",
    "cut",
    "tr",
    "less",
    "more",
    "jq",
    "yq",
    "echo",
    "printf",
    "true",
    "false",
    "env",
    "printenv",
    // Read-only PowerShell cmdlets (compared case-insensitively)
    "get-childitem",
    "get-content",
    "select-string",
    "get-location",
    "test-path",
    "measure-object",
    "select-object",
    "sort-object",
    "write-output",
];

const SAFE_GIT_SUBCOMMANDS: &[&str] = &[
    "status", "diff", "log", "show", "branch", "tag", "rev-parse", "ls-files", "ls-tree",
    "describe", "shortlog", "blame",
];

/// Read-only inspection and worker-handoff tools on `flint-orchestration` safe to invoke via
/// `flint-mcp call flint-orchestration <tool> '<JSON>'` without mutating workspace files.
const SAFE_FLINT_ORCHESTRATION_TOOLS: &[&str] = &[
    "item_list",
    "item_show",
    "worker_list",
    "worker_read",
    "memory_search",
    "super_agent_overview",
    "super_agent_list_sessions",
    "super_agent_chief_search",
    "super_agent_patrol",
    "super_agent_handoff",
    "job_list",
    "job_status",
    "fingerprint_browser_status",
    "fingerprint_browser_list_profiles",
];

#[derive(Debug, Clone, PartialEq, Eq)]
enum ShellToken {
    Word(String),
    Pipe,
    And,
}

/// Tokenize a single-line shell command while respecting single/double quotes and rejecting any
/// unsafe unquoted redirection, subshell, backgrounding, or command chaining (`;`, `||`).
/// Benign stderr-only redirections (`2>/dev/null`, `2>&1`, `2>nul`, `2>$null`) are skipped.
fn tokenize_readonly_shell(command: &str) -> Option<Vec<ShellToken>> {
    let bytes = command.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut tokens = Vec::new();
    let mut current = String::new();
    let mut in_word = false;

    while i < len {
        let b = bytes[i];
        match b {
            b'\n' | b'\r' => return None,
            b' ' | b'\t' => {
                if in_word {
                    tokens.push(ShellToken::Word(std::mem::take(&mut current)));
                    in_word = false;
                }
                i += 1;
            }
            b'\'' => {
                in_word = true;
                i += 1;
                let start = i;
                while i < len && bytes[i] != b'\'' {
                    i += 1;
                }
                if i >= len {
                    return None; // Unterminated single quote
                }
                current.push_str(&command[start..i]);
                i += 1;
            }
            b'"' => {
                in_word = true;
                i += 1;
                while i < len && bytes[i] != b'"' {
                    if bytes[i] == b'\\' && i + 1 < len {
                        let next = command[i + 1..].chars().next()?;
                        current.push(next);
                        i += 1 + next.len_utf8();
                        continue;
                    }
                    // Reject command substitution inside double quotes.
                    if bytes[i] == b'`'
                        || (bytes[i] == b'$' && i + 1 < len && bytes[i + 1] == b'(')
                    {
                        return None;
                    }
                    let ch = command[i..].chars().next()?;
                    current.push(ch);
                    i += ch.len_utf8();
                }
                if i >= len {
                    return None; // Unterminated double quote
                }
                i += 1;
            }
            b'\\' if i + 1 < len => {
                in_word = true;
                let next = command[i + 1..].chars().next()?;
                current.push(next);
                i += 1 + next.len_utf8();
            }
            b';' | b'`' => return None,
            b'$' if i + 1 < len && bytes[i + 1] == b'(' => return None,
            b'<' if i + 1 < len && bytes[i + 1] == b'(' => return None,
            b'>' => return None,
            b'2' if !in_word && i + 1 < len && bytes[i + 1] == b'>' => {
                // Allow strictly harmless stderr-only redirections (`2>&1`, `2>/dev/null`, `2>nul`, `2>$null`).
                let rest = &command[i + 2..];
                let rest_trimmed = rest.trim_start_matches([' ', '\t']);
                let ws_skip = rest.len() - rest_trimmed.len();
                if let Some(after_amp1) = rest_trimmed.strip_prefix("&1") {
                    let boundary = after_amp1
                        .chars()
                        .next()
                        .is_none_or(|c| c.is_ascii_whitespace() || matches!(c, '|' | '&' | ';'));
                    if boundary {
                        i += 2 + ws_skip + 2;
                        continue;
                    }
                    return None;
                }
                let target_end = rest_trimmed
                    .find(|c: char| c.is_ascii_whitespace() || matches!(c, '|' | '&' | ';' | '>'))
                    .unwrap_or(rest_trimmed.len());
                let target = &rest_trimmed[..target_end];
                if matches!(
                    target.to_ascii_lowercase().as_str(),
                    "/dev/null" | "nul" | "$null"
                ) {
                    i += 2 + ws_skip + target_end;
                } else {
                    return None;
                }
            }
            b'|' => {
                if i + 1 < len && bytes[i + 1] == b'|' {
                    return None; // Reject `||`
                }
                if in_word {
                    tokens.push(ShellToken::Word(std::mem::take(&mut current)));
                    in_word = false;
                }
                tokens.push(ShellToken::Pipe);
                i += 1;
            }
            b'&' => {
                if i + 1 < len && bytes[i + 1] == b'&' {
                    if in_word {
                        tokens.push(ShellToken::Word(std::mem::take(&mut current)));
                        in_word = false;
                    }
                    tokens.push(ShellToken::And);
                    i += 2;
                } else {
                    return None; // Reject backgrounding `&`
                }
            }
            _ => {
                in_word = true;
                let ch = command[i..].chars().next()?;
                current.push(ch);
                i += ch.len_utf8();
            }
        }
    }

    if in_word {
        tokens.push(ShellToken::Word(current));
    }
    Some(tokens)
}

fn is_safe_readonly_segment(words: &[&str], allow_cd: bool) -> bool {
    let Some((&first, rest)) = words.split_first() else {
        return false;
    };
    let bin = Path::new(first)
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or(first)
        .to_ascii_lowercase();

    if allow_cd && (bin == "cd" || bin == "set-location") {
        // Allow simple directory change (no empty/mutating side effects).
        return rest.len() <= 1;
    }
    if bin == "git" {
        let sub = rest.iter().copied().find(|t| !t.starts_with('-'));
        return sub.is_some_and(|s| SAFE_GIT_SUBCOMMANDS.contains(&s));
    }
    if bin == "find" {
        return !rest.iter().any(|t| {
            matches!(
                *t,
                "-delete" | "-exec" | "-execdir" | "-ok" | "-okdir" | "-fprint" | "-fprintf"
            )
        });
    }
    if bin == "sed" {
        return !rest.iter().any(|t| *t == "-i" || t.starts_with("-i"));
    }
    if bin == "flint-mcp" {
        let Some(&op) = rest.first() else {
            return false;
        };
        if op.eq_ignore_ascii_case("tools") {
            return true;
        }
        if op.eq_ignore_ascii_case("call") {
            let server = rest.get(1).copied().unwrap_or("");
            let tool = rest.get(2).copied().unwrap_or("");
            return server == "flint-orchestration"
                && SAFE_FLINT_ORCHESTRATION_TOOLS.contains(&tool);
        }
        return false;
    }
    READONLY_BINARIES.contains(&bin.as_str())
}

/// Classify whether a shell command is strictly read-only and safe to auto-approve in Smart or
/// ReadOnly mode.
///
/// Respects single/double-quoted data arguments (so `rg 'a|b'` or `flint-mcp` JSON arguments with
/// punctuation are not misclassified), allows benign stderr redirects (`2>/dev/null`, `2>&1`) and
/// `&&` chains of strictly read-only / `cd` commands, and rejects any file redirection (`>`, `>>`),
/// command substitution (`` ` ``, `$(`), `;`, `||`, background `&`, or mutating/unknown command.
pub fn classify_command_safety(command: &str) -> CommandSafety {
    let trimmed = command.trim();
    if trimmed.is_empty() {
        return CommandSafety::RequiresApproval;
    }
    let Some(tokens) = tokenize_readonly_shell(trimmed) else {
        return CommandSafety::RequiresApproval;
    };
    if tokens.is_empty() {
        return CommandSafety::RequiresApproval;
    }

    // Split on `&&` chains, then split each chain on `|` pipelines.
    let mut chain_idx = 0usize;
    let chains: Vec<&[ShellToken]> = tokens
        .split(|t| matches!(t, ShellToken::And))
        .collect();
    if chains.is_empty() {
        return CommandSafety::RequiresApproval;
    }
    for chain in chains {
        if chain.is_empty() {
            return CommandSafety::RequiresApproval;
        }
        let pipes: Vec<&[ShellToken]> = chain
            .split(|t| matches!(t, ShellToken::Pipe))
            .collect();
        let allow_cd = pipes.len() == 1 && chain_idx == 0;
        for pipe_seg in pipes {
            if pipe_seg.is_empty() {
                return CommandSafety::RequiresApproval;
            }
            let words: Vec<&str> = pipe_seg
                .iter()
                .filter_map(|t| match t {
                    ShellToken::Word(w) => Some(w.as_str()),
                    _ => None,
                })
                .collect();
            if !is_safe_readonly_segment(&words, allow_cd) {
                return CommandSafety::RequiresApproval;
            }
        }
        chain_idx += 1;
    }
    CommandSafety::SafeReadOnly
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filters_env_secrets_when_requested() {
        let mut base = HashMap::new();
        base.insert("PATH".into(), "/usr/bin".into());
        base.insert("OPENAI_API_KEY".into(), "sk-secret".into());
        base.insert("MY_TOKEN".into(), "tok".into());
        base.insert("NORMAL_VAR".into(), "ok".into());

        let policy = ShellEnvPolicy {
            inherit: "all".into(),
            ignore_default_excludes: false,
            exclude: vec!["NORMAL_*".into()],
            include_only: vec![],
            set: HashMap::from([("ADDED".into(), "1".into())]),
        };
        let filtered = filter_env(&base, Some(&policy));
        assert_eq!(filtered.get("PATH").map(String::as_str), Some("/usr/bin"));
        assert_eq!(filtered.get("ADDED").map(String::as_str), Some("1"));
        assert!(!filtered.contains_key("OPENAI_API_KEY"));
        assert!(!filtered.contains_key("MY_TOKEN"));
        assert!(!filtered.contains_key("NORMAL_VAR"));
    }

    #[test]
    fn classifies_readonly_vs_mutating_commands_conservatively() {
        assert_eq!(
            classify_command_safety("git status"),
            CommandSafety::SafeReadOnly
        );
        assert_eq!(
            classify_command_safety("rg TODO src | head -n 20"),
            CommandSafety::SafeReadOnly
        );
        assert_eq!(
            classify_command_safety("sed -n '1,40p' Cargo.toml"),
            CommandSafety::SafeReadOnly
        );
        assert_eq!(
            classify_command_safety("sed -i 's/a/b/' Cargo.toml"),
            CommandSafety::RequiresApproval
        );
        assert_eq!(
            classify_command_safety("ls > out.txt"),
            CommandSafety::RequiresApproval
        );
        assert_eq!(
            classify_command_safety("git push origin main"),
            CommandSafety::RequiresApproval
        );
        assert_eq!(
            classify_command_safety("rm -rf build"),
            CommandSafety::RequiresApproval
        );
        // Read-only commands with echo, stderr redirects, quoted regex, cd && ls, and flint-mcp
        assert_eq!(
            classify_command_safety("echo ok"),
            CommandSafety::SafeReadOnly
        );
        assert_eq!(
            classify_command_safety("ls -la 2>/dev/null"),
            CommandSafety::SafeReadOnly
        );
        assert_eq!(
            classify_command_safety("rg 'foo|bar;baz' src/ 2>&1 | head -n 20"),
            CommandSafety::SafeReadOnly
        );
        assert_eq!(
            classify_command_safety("cd src && ls -la"),
            CommandSafety::SafeReadOnly
        );
        assert_eq!(
            classify_command_safety("flint-mcp tools flint-orchestration"),
            CommandSafety::SafeReadOnly
        );
        assert_eq!(
            classify_command_safety(
                "flint-mcp call flint-orchestration memory_search '{\"query\":\"foo; bar | baz\"}'"
            ),
            CommandSafety::SafeReadOnly
        );
        assert_eq!(
            classify_command_safety(
                "flint-mcp call flint-orchestration super_agent_handoff '{\"workerId\":\"wrk_1\",\"summary\":\"done\"}'"
            ),
            CommandSafety::SafeReadOnly
        );
        // Mutating flint-mcp calls and shell injections MUST still require approval
        assert_eq!(
            classify_command_safety(
                "flint-mcp call flint-orchestration worker_start '{\"prompt\":\"edit\"}'"
            ),
            CommandSafety::RequiresApproval
        );
        assert_eq!(
            classify_command_safety("echo \"$(rm -rf /tmp/x)\""),
            CommandSafety::RequiresApproval
        );
        assert_eq!(
            classify_command_safety("cd src && rm -rf build"),
            CommandSafety::RequiresApproval
        );
        assert_eq!(
            classify_command_safety("ls 2>err.log"),
            CommandSafety::RequiresApproval
        );
    }

    #[tokio::test]
    async fn detached_child_survives_normal_shell_exit() {
        let tmp = tempfile::tempdir().unwrap();
        let shell = detect_shell(None);
        let outfile = tmp.path().join("out.txt");
        let marker = tmp.path().join("survived.txt");
        let command = match shell.flavor {
            ShellFlavor::Bash => {
                "(sleep 0.4 && printf 'ALIVE' > survived.txt) </dev/null >/dev/null 2>&1 &"
            }
            ShellFlavor::PowerShell => {
                "Start-Process powershell.exe -WindowStyle Hidden -ArgumentList '-NoProfile','-NonInteractive','-Command','Start-Sleep -Milliseconds 400; Set-Content -NoNewline -Path survived.txt -Value ALIVE'"
            }
        };
        let env: HashMap<String, String> = std::env::vars().collect();
        let res = run_shell_command(ShellRunRequest {
            command,
            workdir: tmp.path(),
            outfile: &outfile,
            timeout_s: 10,
            max_output_chars: 4000,
            shell: &shell,
            env,
            cancel: CancellationToken::new(),
        })
        .await
        .unwrap();
        assert_eq!(res.exit_code, 0);
        assert!(!res.killed_by_timeout);
        assert!(!res.cancelled);

        let mut survived = false;
        for _ in 0..30 {
            if std::fs::read_to_string(&marker)
                .map(|s| s == "ALIVE")
                .unwrap_or(false)
            {
                survived = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(
            survived,
            "detached background child must survive normal exit 0 (not be killed by KILL_ON_JOB_CLOSE)"
        );
    }
}
