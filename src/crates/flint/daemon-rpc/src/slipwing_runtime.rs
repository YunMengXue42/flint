//! Managed bundled Slipwing MCP runtime for `flint-daemon`.
//!
//! Zero-Tauri equivalent of `src/apps/desktop/src/slipwing_runtime.rs`:
//! - Auto-detects the bundled Slipwing directory across Electron packaged
//!   (`<AppRoot>/resources/bin/flint-daemon.exe` -> `<AppRoot>/resources/resources/slipwing`),
//!   Tauri packaged (`<ExeDir>/resources/slipwing`), and workspace dev
//!   (`src/apps/desktop/resources/slipwing`) layouts.
//! - Reads `bundle.json` for version metadata and probes Node.js >= 22.
//! - Manages the runtime-only ephemeral stdio MCP server (`flint-slipwing`) in
//!   [`ExtensionsStore`] and shares it with [`DaemonAcpBridge`] when
//!   `ai.slipwing_share_with_acp` is enabled.
//! - Injects managed fingerprint Chromium environment variables via
//!   [`DaemonFingerprintBrowserRuntime::resolve_slipwing_env`].

use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::{Arc, RwLock as StdRwLock};
use std::time::Duration;

use log::{info, warn};
use openbitfun_acp::client::AcpExtraStdioMcpServer;
use openbitfun_core::util::process_manager;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::sync::Mutex;
use tokio::time::{timeout, Instant};

use crate::acp_bridge::DaemonAcpBridge;
use crate::config::ConfigStore;
use crate::extensions::ExtensionsStore;
use crate::fingerprint_browser_runtime::DaemonFingerprintBrowserRuntime;
use crate::DaemonEventBus;

pub const SLIPWING_MCP_SERVER_ID: &str = "flint-slipwing";
pub const SLIPWING_MCP_SERVER_NAME: &str = "slipwing";
pub const SLIPWING_MIN_NODE_MAJOR: u32 = 22;
pub const SLIPWING_VALID_MODES: [&str; 4] = ["background", "watch", "record", "direct"];
pub const SLIPWING_VALID_BROWSERS: [&str; 4] = ["clean", "chrome", "edge", "space"];
pub const SLIPWING_WEB_SESSION: &str = "agent-desktop-web";
/// The user's own Microsoft Edge, connected over CDP from its `DevToolsActivePort` file.
pub const SLIPWING_EDGE_BROWSER: &str = "edge";
/// Actionable guidance shown whenever an Edge connect cannot reach remote debugging.
pub const EDGE_REMOTE_DEBUGGING_GUIDE: &str = "Microsoft Edge is not reachable with remote debugging. Open edge://inspect/#remote-debugging in Edge, enable remote debugging, then connect again. 请在 Edge 地址栏打开 edge://inspect/#remote-debugging 并开启远程调试后再连接。";
// The bundle allows 120s for Chrome approval. The renderer/IPC deadline
// should exceed this *whole RPC* budget, not just the CLI's approval window.
const CONNECT_BUDGET: Duration = Duration::from_secs(125);
const PREFS_BUDGET: Duration = Duration::from_secs(15);
const DISCONNECT_BUDGET: Duration = Duration::from_secs(15);
const PROBE_BUDGET: Duration = Duration::from_secs(3);
const OUTPUT_LIMIT: usize = 64 * 1024; // per pipe

/// Validates an optional Slipwing CDP endpoint URL:
/// - rejects `-`-prefixed flag strings, whitespace, and control characters;
/// - requires `http`, `https`, `ws`, or `wss` scheme;
/// - requires a loopback host (`127.0.0.0/8`, `localhost`, or `[::1]`) and forbids embedded credentials.
fn validate_loopback_cdp_url(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("Slipwing CDP URL must not be empty".to_string());
    }
    if trimmed.starts_with('-') {
        return Err("Slipwing CDP URL must not start with '-'".to_string());
    }
    if trimmed.chars().any(|c| c.is_control() || c.is_whitespace()) {
        return Err("Slipwing CDP URL must not contain control characters or whitespace".to_string());
    }
    let parsed = url::Url::parse(trimmed)
        .map_err(|_| "Slipwing CDP URL is not a valid URL".to_string())?;
    if !matches!(parsed.scheme(), "http" | "https" | "ws" | "wss") {
        return Err(format!(
            "Slipwing CDP URL scheme '{}' is not allowed",
            parsed.scheme()
        ));
    }
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err("Slipwing CDP URL must not contain credentials".to_string());
    }
    let is_loopback = match parsed.host() {
        Some(url::Host::Domain(domain)) => domain
            .trim_end_matches('.')
            .eq_ignore_ascii_case("localhost"),
        Some(url::Host::Ipv4(ip)) => std::net::IpAddr::V4(ip).is_loopback(),
        Some(url::Host::Ipv6(ip)) => std::net::IpAddr::V6(ip).is_loopback(),
        None => false,
    };
    if !is_loopback {
        return Err(
            "Slipwing CDP URL must target a loopback host (127.0.0.0/8, localhost, or [::1])"
                .to_string(),
        );
    }
    Ok(trimmed.to_string())
}

/// 判断 URL 是否为 Wisp WebDriver BiDi 端点（`ws://`/`wss://` 且路径不以 `/devtools/` 开头），
/// 与 `slipwing/lib/web-page.js` 中的 `bidiTarget()` 保持一致。
fn is_wisp_bidi_url(raw: &str) -> bool {
    let Ok(parsed) = url::Url::parse(raw.trim()) else {
        return false;
    };
    if !matches!(parsed.scheme(), "ws" | "wss") {
        return false;
    }
    !parsed.path().to_ascii_lowercase().starts_with("/devtools/")
}

/// 组装 `workflow.js connect` CLI 参数：
/// - 仅当调用方省略 `browser` 且传入 Wisp BiDi 端点时允许自动走 Wisp（省略 `--browser`）；
/// - 显式指定 `chrome` / `edge` 时若端点为 Wisp BiDi（如 `/session`）直接拒错，否则始终透传 `--browser`。
fn build_connect_cli_args(
    explicit_browser: Option<&str>,
    target: &str,
    resolved_cdp_url: Option<&str>,
) -> Result<Vec<String>, String> {
    if let (Some(explicit), Some(url)) = (explicit_browser, resolved_cdp_url) {
        if is_wisp_bidi_url(url) {
            return Err(format!(
                "connect --browser {explicit} takes a DevTools address, not a Wisp BiDi engine address."
            ));
        }
    }
    let mut args = match resolved_cdp_url {
        Some(url) => vec!["connect".to_string(), "--cdp".to_string(), url.to_string()],
        None => vec!["connect".to_string()],
    };
    let keep_implicit_wisp =
        explicit_browser.is_none() && resolved_cdp_url.is_some_and(is_wisp_bidi_url);
    if !keep_implicit_wisp {
        args.push("--browser".to_string());
        args.push(target.to_string());
    }
    Ok(args)
}

/// Resolves loopback socket addresses for a validated Wisp BiDi WebSocket URL.
/// Returns `None` for non-loopback hosts or URLs missing an explicit port.
fn parse_loopback_socket_addrs(raw_url: &str) -> Option<Vec<std::net::SocketAddr>> {
    let parsed = url::Url::parse(raw_url.trim()).ok()?;
    let port = parsed.port()?;
    match parsed.host()? {
        url::Host::Ipv4(ip) if std::net::IpAddr::V4(ip).is_loopback() => {
            Some(vec![std::net::SocketAddr::from((ip, port))])
        }
        url::Host::Ipv6(ip) if std::net::IpAddr::V6(ip).is_loopback() => {
            Some(vec![std::net::SocketAddr::from((ip, port))])
        }
        url::Host::Domain(domain)
            if domain
                .trim_end_matches('.')
                .eq_ignore_ascii_case("localhost") =>
        {
            Some(vec![
                std::net::SocketAddr::from(([127, 0, 0, 1], port)),
                std::net::SocketAddr::from(([0, 0, 0, 0, 0, 0, 0, 1], port)),
            ])
        }
        _ => None,
    }
}

/// Lightweight loopback-only TCP reachability probe for a Wisp BiDi endpoint.
///
/// Bypasses system/HTTP proxies completely and never sends `session.new`, so it
/// will not occupy Camoufox's single active WebDriver BiDi session slot.
async fn probe_wisp_bidi_reachable(bidi_url: &str, budget: Duration) -> bool {
    let Some(addrs) = parse_loopback_socket_addrs(bidi_url) else {
        return false;
    };
    for addr in addrs {
        if let Ok(Ok(_stream)) = timeout(budget, tokio::net::TcpStream::connect(addr)).await {
            return true;
        }
    }
    false
}

/// Resolves `AGENT_BROWSER_IDLE_TIMEOUT_MS` for `agent-browser` probe calls:
/// honors an explicit non-negative integer env var, otherwise defaults to
/// `"0"` for user browser takeover routes (Chrome/Edge) or `"180000"`.
fn resolve_probe_idle_timeout_ms(is_user_takeover: bool) -> String {
    if let Some(raw) = std::env::var("AGENT_BROWSER_IDLE_TIMEOUT_MS")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty() && s.parse::<u64>().is_ok())
    {
        return raw;
    }
    if is_user_takeover {
        "0".to_string()
    } else {
        "180000".to_string()
    }
}

/// Validates a persisted Slipwing browser session identifier before passing it to CLI flags.
fn is_safe_slipwing_session_id(session: &str) -> bool {
    let trimmed = session.trim();
    !trimmed.is_empty()
        && trimmed.len() <= 128
        && !trimmed.starts_with('-')
        && trimmed
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
}

/// Ensures Slipwing's state directory exists with a private protected DACL on Windows
/// (only current user, SYSTEM, and Administrators).
///
/// Reuses the bundled `scripts/initialize-state.ps1` so both fresh installs and existing
/// directories that previously inherited untrusted ACEs (such as `CodexSandboxUsers` from
/// `AppData\Roaming`) are tightened using SID-based rules instead of localized names.
fn ensure_private_slipwing_state_dir(slipwing_root: &Path, data_dir: &Path) {
    #[cfg(target_os = "windows")]
    {
        let script_path = slipwing_root.join("scripts").join("initialize-state.ps1");
        if script_path.is_file() {
            if let Ok(script) = std::fs::read_to_string(&script_path) {
                let sys_root = std::env::var_os("SystemRoot")
                    .map(PathBuf::from)
                    .unwrap_or_else(|| PathBuf::from(r"C:\Windows"));
                let powershell = sys_root
                    .join("System32")
                    .join("WindowsPowerShell")
                    .join("v1.0")
                    .join("powershell.exe");
                match process_manager::create_command(&powershell)
                    .args(["-NoProfile", "-NonInteractive", "-Command", &script])
                    .env("AGENT_DESKTOP_HOME", data_dir)
                    .output()
                {
                    Ok(out) if out.status.success() => return,
                    Ok(out) => {
                        warn!(
                            "Slipwing state directory ACL initialization returned non-zero: {}",
                            String::from_utf8_lossy(&out.stderr).trim()
                        );
                        return;
                    }
                    Err(err) => {
                        warn!("Failed to invoke Slipwing ACL initializer: {}", err);
                        return;
                    }
                }
            }
        }
        // Fallback when running with a minimal/mock bundle lacking initialize-state.ps1.
        let _ = std::fs::create_dir_all(data_dir);
    }
    #[cfg(not(target_os = "windows"))]
    {
        let _ = slipwing_root;
        let _ = std::fs::create_dir_all(data_dir);
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SlipwingBrowserConnectionStatus {
    /// `"connected"` | `"stale"` | `"disconnected"`
    pub status: String,
    pub connected: bool,
    pub route_saved: bool,
    /// Present only on a disconnect receipt. Removing a route is not proof
    /// that a CDP session ended (nor permission to close the user's browser).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub route_forgotten: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connection_released: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disconnect_note: Option<String>,
    pub session: Option<String>,
    pub cdp_url: Option<String>,
    /// Present only when the saved route is a Wisp BiDi engine route
    /// (`{engine: "wisp", bidi: "ws://loopback:port/session"}`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bidi_url: Option<String>,
    pub tabs: Option<usize>,
    pub chrome_installed: bool,
    pub chrome_running: bool,
    pub remote_debugging_ready: bool,
    /// Microsoft Edge probe results; older hosts that never probed Edge keep
    /// them `false` on the wire, so clients must treat them as additive.
    #[serde(default)]
    pub edge_installed: bool,
    #[serde(default)]
    pub edge_running: bool,
    #[serde(default)]
    pub edge_remote_debugging_ready: bool,
    /// Which browser the saved route points at when it can be told apart:
    /// `"chrome"` (auto-connect), `"edge"` (route recorded `browser: "edge"`),
    /// `"wisp"` (BiDi engine), or `None` for a custom CDP endpoint of unknown kind.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connected_browser: Option<String>,
    pub error: Option<String>,
}

impl Default for SlipwingBrowserConnectionStatus {
    fn default() -> Self {
        Self {
            status: "disconnected".to_string(),
            connected: false,
            route_saved: false,
            route_forgotten: None,
            connection_released: None,
            disconnect_note: None,
            session: None,
            cdp_url: None,
            bidi_url: None,
            tabs: None,
            chrome_installed: false,
            chrome_running: false,
            remote_debugging_ready: false,
            edge_installed: false,
            edge_running: false,
            edge_remote_debugging_ready: false,
            connected_browser: None,
            error: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SlipwingPreferenceOutcome {
    pub config_saved: bool,
    pub runtime_applied: bool,
    pub retryable: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SlipwingStatusPayload {
    pub supported: bool,
    pub engine: String,
    pub bundled: bool,
    pub bundle_version: Option<String>,
    pub node_available: bool,
    pub node_supported: bool,
    pub node_version: Option<String>,
    /// Node.js 运行时来源：`"bundled"` | `"system"` | `None`（旧版宿主省略时兼容为 None）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_source: Option<String>,
    pub running: bool,
    pub status: String,
    pub tool_count: usize,
    pub default_mode: String,
    pub default_browser: String,
    pub share_with_acp: bool,
    pub data_dir: String,
    pub error: Option<String>,
    pub browser_connection: SlipwingBrowserConnectionStatus,
    /// Additive to set-default responses; ordinary/older status payloads
    /// have no mutation receipt.
    #[serde(flatten)]
    pub preference_outcome: Option<SlipwingPreferenceOutcome>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum NodeRuntimeSource {
    Bundled,
    System,
}

impl NodeRuntimeSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Bundled => "bundled",
            Self::System => "system",
        }
    }
}

#[derive(Debug, Clone)]
pub struct NodeRuntimeProbe {
    pub command: PathBuf,
    pub version: String,
    pub major: u32,
    pub source: NodeRuntimeSource,
}

#[derive(Debug, Clone)]
struct SlipwingAiSettings {
    computer_use_enabled: bool,
    computer_use_engine: String,
    slipwing_default_mode: String,
    slipwing_default_browser: String,
    slipwing_share_with_acp: bool,
}

impl Default for SlipwingAiSettings {
    fn default() -> Self {
        Self {
            // Match `openbitfun_core::service::config::types::AIConfig::default()`.
            computer_use_enabled: true,
            computer_use_engine: if cfg!(target_os = "windows") {
                "slipwing".to_string()
            } else {
                "native".to_string()
            },
            slipwing_default_mode: "background".to_string(),
            slipwing_default_browser: "clean".to_string(),
            slipwing_share_with_acp: true,
        }
    }
}

/// Exact path Slipwing uses for its persisted Chrome route (`AGENT_DESKTOP_HOME + "-web-route.json"`).
pub fn web_route_file(data_dir: &Path) -> PathBuf {
    let mut os = data_dir.as_os_str().to_os_string();
    os.push("-web-route.json");
    PathBuf::from(os)
}

struct ConnectedRoute<'a> {
    cdp_url: Option<&'a str>,
    tabs: usize,
}

#[derive(Debug, Clone, Default)]
struct ParsedWebRoute {
    session: String,
    cdp_url: Option<String>,
    bidi_url: Option<String>,
    /// `browser: "edge"` is recorded by the bundled CLI when a connect targeted Edge.
    browser: Option<String>,
    /// `engine: "wisp"` is recorded when a connect targeted the BiDi engine.
    engine: Option<String>,
    /// `flags: ["--auto-connect"]` marks the user's own Chrome channel.
    auto_connect: bool,
}

fn read_saved_web_route(data_dir: &Path) -> Option<ParsedWebRoute> {
    let raw = std::fs::read_to_string(web_route_file(data_dir)).ok()?;
    let json: Value = serde_json::from_str(&raw).ok()?;
    let session = json
        .get("session")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(SLIPWING_WEB_SESSION)
        .to_string();
    let cdp_url = json
        .get("flags")
        .and_then(Value::as_array)
        .and_then(|flags| {
            let mut iter = flags.iter().filter_map(Value::as_str);
            while let Some(flag) = iter.next() {
                if let Some(inline) = flag.strip_prefix("--cdp=") {
                    let value = inline.trim();
                    return (!value.is_empty()).then(|| value.to_string());
                }
                if flag == "--cdp" {
                    return iter
                        .next()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string);
                }
            }
            None
        });
    // A Wisp route carries the engine address instead of CDP flags; only a
    // loopback BiDi address is ever surfaced, an unsafe one is ignored.
    let bidi_url = json
        .get("bidi")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .and_then(|raw| validate_loopback_cdp_url(raw).ok());
    let browser = json
        .get("browser")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let engine = json
        .get("engine")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let auto_connect = json
        .get("flags")
        .and_then(Value::as_array)
        .is_some_and(|flags| flags.iter().any(|f| f.as_str() == Some("--auto-connect")));
    Some(ParsedWebRoute { session, cdp_url, bidi_url, browser, engine, auto_connect })
}

/// Best-effort identity of the browser a saved route points at. A custom CDP
/// endpoint without a recorded `browser` stays `None` instead of guessing.
fn route_browser_kind(route: &ParsedWebRoute) -> Option<String> {
    if route.engine.as_deref() == Some("wisp") || route.bidi_url.is_some() {
        return Some("wisp".to_string());
    }
    if let Some(browser) = route.browser.as_deref() {
        if SLIPWING_VALID_BROWSERS.contains(&browser) && browser != "clean" {
            return Some(browser.to_string());
        }
    }
    if route.auto_connect {
        return Some("chrome".to_string());
    }
    None
}

fn read_slipwing_pref(data_dir: &Path, key: &str) -> Option<String> {
    let raw = std::fs::read_to_string(data_dir.join("preferences.json")).ok()?;
    let trimmed = raw.trim_start_matches('\u{feff}');
    let json: Value = serde_json::from_str(trimmed).ok()?;
    let value = json
        .get("everywhere")
        .and_then(|v| v.get(key))
        .and_then(Value::as_str)
        .map(str::trim)?;
    Some(value.to_string())
}

#[allow(dead_code)]
fn agent_browser_binary(root: &Path) -> Option<PathBuf> {
    #[cfg(target_os = "windows")]
    let candidate = root
        .join("browser")
        .join("bin")
        .join("agent-browser-win32-x64.exe");
    #[cfg(not(target_os = "windows"))]
    let candidate = root.join("browser").join("bin").join("agent-browser");

    candidate.is_file().then_some(candidate)
}

async fn probe_local_chrome_environment() -> (bool, bool, bool) {
    #[cfg(all(target_os = "windows", not(test)))]
    {
        let (chrome_installed, remote_debugging_ready) = tokio::task::spawn_blocking(|| {
            let mut install_candidates: Vec<PathBuf> = Vec::new();
            for env_key in ["ProgramFiles", "ProgramFiles(x86)", "LOCALAPPDATA"] {
                if let Ok(base) = std::env::var(env_key) {
                    if !base.is_empty() {
                        install_candidates.push(
                            PathBuf::from(base)
                                .join("Google")
                                .join("Chrome")
                                .join("Application")
                                .join("chrome.exe"),
                        );
                    }
                }
            }
            let chrome_installed = install_candidates.iter().any(|p| p.is_file());

            let remote_debugging_ready = std::env::var("LOCALAPPDATA")
                .ok()
                .filter(|s| !s.is_empty())
                .map(|local| {
                    PathBuf::from(local)
                        .join("Google")
                        .join("Chrome")
                        .join("User Data")
                        .join("DevToolsActivePort")
                })
                .and_then(|p| std::fs::read_to_string(p).ok())
                .is_some_and(|content| !content.trim().is_empty());

            (chrome_installed, remote_debugging_ready)
        })
        .await
        .unwrap_or_default();

        let mut cmd = process_manager::create_command("tasklist");
        cmd.args(["/FI", "IMAGENAME eq chrome.exe", "/FO", "CSV", "/NH"]);
        let chrome_running = run_command_with_timeout(cmd, PROBE_BUDGET)
            .await
            .ok()
            .filter(|out| out.status.success())
            .is_some_and(|out| {
                String::from_utf8_lossy(&out.stdout)
                    .to_ascii_lowercase()
                    .contains("chrome.exe")
            });

        (chrome_installed, chrome_running, remote_debugging_ready)
    }

    #[cfg(not(all(target_os = "windows", not(test))))]
    {
        (false, false, false)
    }
}

/// Parses `%LOCALAPPDATA%\Microsoft\Edge\User Data\DevToolsActivePort`:
/// line 1 is the debug port, line 2 the browser WebSocket path.
#[allow(dead_code)] // live behind the Windows probe/tests on other hosts
fn parse_devtools_active_port(content: &str) -> Result<(u16, String), String> {
    let mut lines = content.lines().map(str::trim).filter(|line| !line.is_empty());
    let port_line = lines
        .next()
        .ok_or_else(|| "DevToolsActivePort file is empty".to_string())?;
    let port: u16 = port_line
        .parse()
        .map_err(|_| format!("DevToolsActivePort port '{port_line}' is not a valid port"))?;
    if port == 0 {
        return Err("DevToolsActivePort port must not be 0".to_string());
    }
    let ws_path = lines
        .next()
        .ok_or_else(|| "DevToolsActivePort file is missing the browser WebSocket path".to_string())?;
    if !ws_path.starts_with('/') {
        return Err(format!(
            "DevToolsActivePort WebSocket path '{ws_path}' must start with '/'"
        ));
    }
    if ws_path.chars().any(|c| c.is_control() || c.is_whitespace()) {
        return Err("DevToolsActivePort WebSocket path must not contain whitespace or control characters".to_string());
    }
    Ok((port, ws_path.to_string()))
}

/// `%LOCALAPPDATA%\Microsoft\Edge\User Data\DevToolsActivePort`.
#[allow(dead_code)] // live behind the Windows probe/tests on other hosts
fn edge_devtools_active_port_path(local_app_data: &Path) -> PathBuf {
    local_app_data
        .join("Microsoft")
        .join("Edge")
        .join("User Data")
        .join("DevToolsActivePort")
}

/// Resolves Edge's loopback browser WebSocket endpoint from its
/// `DevToolsActivePort` file. Pure over the provided base directory, so tests
/// can exercise it on every host.
#[allow(dead_code)] // live behind the Windows probe/tests on other hosts
fn edge_cdp_url_from_local_app_data(local_app_data: &str) -> Result<String, String> {
    let base = local_app_data.trim();
    if base.is_empty() {
        return Err(EDGE_REMOTE_DEBUGGING_GUIDE.to_string());
    }
    let path = edge_devtools_active_port_path(Path::new(base));
    let content = std::fs::read_to_string(&path).map_err(|err| {
        format!(
            "{EDGE_REMOTE_DEBUGGING_GUIDE} (read {}: {err})",
            path.display()
        )
    })?;
    let (port, ws_path) = parse_devtools_active_port(&content)?;
    let url = format!("ws://127.0.0.1:{port}{ws_path}");
    // Defense in depth: the address we hand to the CLI must pass the same
    // loopback validation an explicit --cdp endpoint goes through.
    validate_loopback_cdp_url(&url).map_err(|err| format!("{EDGE_REMOTE_DEBUGGING_GUIDE} ({err})"))?;
    Ok(url)
}

async fn probe_local_edge_environment() -> (bool, bool, bool) {
    #[cfg(all(target_os = "windows", not(test)))]
    {
        let (edge_installed, edge_remote_debugging_ready) = tokio::task::spawn_blocking(|| {
            let mut install_candidates: Vec<PathBuf> = Vec::new();
            for env_key in ["ProgramFiles", "ProgramFiles(x86)", "LOCALAPPDATA"] {
                if let Ok(base) = std::env::var(env_key) {
                    if !base.is_empty() {
                        install_candidates.push(
                            PathBuf::from(base)
                                .join("Microsoft")
                                .join("Edge")
                                .join("Application")
                                .join("msedge.exe"),
                        );
                    }
                }
            }
            let edge_installed = install_candidates.iter().any(|p| p.is_file());

            let edge_remote_debugging_ready = std::env::var("LOCALAPPDATA")
                .ok()
                .filter(|s| !s.is_empty())
                .map(|local| {
                    edge_devtools_active_port_path(Path::new(&local))
                })
                .and_then(|p| std::fs::read_to_string(p).ok())
                .is_some_and(|content| parse_devtools_active_port(&content).is_ok());

            (edge_installed, edge_remote_debugging_ready)
        })
        .await
        .unwrap_or_default();

        let mut cmd = process_manager::create_command("tasklist");
        cmd.args(["/FI", "IMAGENAME eq msedge.exe", "/FO", "CSV", "/NH"]);
        let edge_running = run_command_with_timeout(cmd, PROBE_BUDGET)
            .await
            .ok()
            .filter(|out| out.status.success())
            .is_some_and(|out| {
                String::from_utf8_lossy(&out.stdout)
                    .to_ascii_lowercase()
                    .contains("msedge.exe")
            });

        (edge_installed, edge_running, edge_remote_debugging_ready)
    }

    #[cfg(not(all(target_os = "windows", not(test))))]
    {
        (false, false, false)
    }
}

#[allow(dead_code)]
fn parse_session_list_contains(stdout: &str, target_session: &str) -> bool {
    let Ok(json) = serde_json::from_str::<Value>(stdout.trim()) else {
        return false;
    };
    let Some(sessions) = json
        .get("data")
        .and_then(|d| d.get("sessions"))
        .and_then(Value::as_array)
    else {
        return false;
    };
    sessions.iter().any(|entry| {
        entry
            .as_str()
            .or_else(|| entry.get("name").and_then(Value::as_str))
            .or_else(|| entry.get("session").and_then(Value::as_str))
            .is_some_and(|name| name == target_session)
    })
}

#[allow(dead_code)]
fn parse_tab_list_count(stdout: &str) -> Option<usize> {
    let json: Value = serde_json::from_str(stdout.trim()).ok()?;
    let ok = json
        .get("success")
        .or_else(|| json.get("ok"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    if !ok {
        return None;
    }
    json.get("data")
        .and_then(|d| d.get("tabs"))
        .and_then(Value::as_array)
        .map(Vec::len)
}

/// Browser command clients can establish a reusable, external CDP session.
/// Own the short-lived CLI, not Chrome or a daemon shared with another
/// client. Cancellation kills the CLI and drops both pipe readers.
async fn run_command_with_timeout(cmd: Command, budget: Duration) -> Result<Output, String> {
    async fn read_pipe(pipe: impl AsyncRead + Unpin) -> std::io::Result<Vec<u8>> {
        let mut bytes = Vec::new();
        pipe.take((OUTPUT_LIMIT + 1) as u64)
            .read_to_end(&mut bytes)
            .await?;
        if bytes.len() > OUTPUT_LIMIT {
            return Err(std::io::Error::other(
                "Slipwing command output limit exceeded",
            ));
        }
        Ok(bytes)
    }

    timeout(budget, async {
        let mut child = tokio::process::Command::from(cmd)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()?;
        let stdout = child.stdout.take().expect("piped stdout");
        let stderr = child.stderr.take().expect("piped stderr");
        let (status, stdout, stderr) =
            tokio::try_join!(child.wait(), read_pipe(stdout), read_pipe(stderr))?;
        Ok::<_, std::io::Error>(Output {
            status,
            stdout,
            stderr,
        })
    })
    .await
    .map_err(|_| format!("Slipwing command timed out after {} ms", budget.as_millis()))?
    .map_err(|err| err.to_string())
}

/// Resolves the bundled Slipwing root directory (`.../slipwing` containing `bin/workflow.js`).
pub fn resolve_slipwing_root() -> Option<PathBuf> {
    let env_override = std::env::var_os("FLINT_SLIPWING_ROOT")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from);
    let exe = std::env::current_exe().ok();
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    resolve_slipwing_root_from(exe.as_deref(), Some(manifest_dir), env_override.as_deref())
}

/// Pure, testable path resolver for bundled Slipwing across Electron, Tauri, and dev layouts.
///
/// Search priority:
/// 1. Explicit `env_override` (`FLINT_SLIPWING_ROOT`)
/// 2. Electron packaged layout: `<exe_dir>/../resources/slipwing`
///    (when `flint-daemon.exe` lives in `<AppRoot>/resources/bin/flint-daemon.exe`
///    and `electron-builder.yml` places Slipwing at `<AppRoot>/resources/resources/slipwing`)
/// 3. `<exe_dir>/../slipwing`
/// 4. Tauri / sibling layout: `<exe_dir>/resources/slipwing` and `<exe_dir>/slipwing`
/// 5. Dev workspace fallback: `<CARGO_MANIFEST_DIR>/../../../apps/desktop/resources/slipwing`
///    and `<CARGO_MANIFEST_DIR>/resources/slipwing`
pub fn resolve_slipwing_root_from(
    current_exe: Option<&Path>,
    manifest_dir: Option<&Path>,
    env_override: Option<&Path>,
) -> Option<PathBuf> {
    let mut candidates = Vec::new();
    if let Some(dir) = env_override {
        candidates.push(dir.to_path_buf());
    }
    if let Some(exe_dir) = current_exe.and_then(Path::parent) {
        if let Some(parent) = exe_dir.parent() {
            candidates.push(parent.join("resources").join("slipwing"));
            candidates.push(parent.join("slipwing"));
        }
        candidates.push(exe_dir.join("resources").join("slipwing"));
        candidates.push(exe_dir.join("slipwing"));
    }
    if let Some(dir) = manifest_dir {
        candidates.push(
            dir.join("..")
                .join("..")
                .join("..")
                .join("apps")
                .join("desktop")
                .join("resources")
                .join("slipwing"),
        );
        candidates.push(dir.join("resources").join("slipwing"));
    }

    candidates
        .into_iter()
        .find(|dir| dir.join("bin").join("workflow.js").is_file())
}

pub fn read_bundle_version(root: &Path) -> Option<String> {
    let raw = std::fs::read_to_string(root.join("bundle.json")).ok()?;
    let json: Value = serde_json::from_str(&raw).ok()?;
    json.get("version")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

pub fn parse_node_major(version_str: &str) -> Option<u32> {
    let trimmed = version_str.trim().trim_start_matches('v');
    trimmed.split('.').next()?.parse::<u32>().ok()
}

/// 解析随包内置独立 Node.js 22+ 的候选路径列表（按优先级去重，仅保留已存在文件）。
///
/// 搜索优先级：
/// 1. 显式环境变量覆盖（`FLINT_NODE_BIN`，兼容 `FLINT_BUNDLED_NODE_PATH`）
/// 2. Electron 打包布局：`<exe_dir>/../node/node(.exe)` 与 `<exe_dir>/../resources/node/node(.exe)`
/// 3. Tauri / 同级布局：`<exe_dir>/node/node(.exe)` 与 `<exe_dir>/resources/node/node(.exe)`
/// 4. 开发工作区回退：`<repo_root>/resources/node/<target_key>/node(.exe)`
pub fn resolve_bundled_node_candidates_from(
    current_exe: Option<&Path>,
    manifest_dir: Option<&Path>,
    env_override: Option<&Path>,
) -> Vec<PathBuf> {
    let binary_name = if cfg!(target_os = "windows") {
        "node.exe"
    } else {
        "node"
    };
    let mut raw_candidates = Vec::new();
    if let Some(explicit) = env_override {
        raw_candidates.push(explicit.to_path_buf());
    }
    if let Some(exe_dir) = current_exe.and_then(Path::parent) {
        // 仅在 Electron `resources/bin/flint-daemon(.exe)` 布局下向上一级寻找资源，
        // 防止同级布局误探测安装目录父级中的同名 Node 可执行文件。
        let is_electron_bin_layout = exe_dir.file_name().is_some_and(|n| n == "bin")
            && exe_dir
                .parent()
                .and_then(Path::file_name)
                .is_some_and(|n| n == "resources");
        if is_electron_bin_layout {
            if let Some(parent) = exe_dir.parent() {
                raw_candidates.push(parent.join("node").join(binary_name));
                raw_candidates.push(parent.join("resources").join("node").join(binary_name));
            }
        }
        raw_candidates.push(exe_dir.join("resources").join("node").join(binary_name));
        raw_candidates.push(exe_dir.join("node").join(binary_name));
    }
    if let Some(dir) = manifest_dir {
        let target_key = if cfg!(all(target_os = "windows", target_arch = "x86_64")) {
            Some("win32-x64")
        } else if cfg!(all(target_os = "macos", target_arch = "aarch64")) {
            Some("darwin-arm64")
        } else {
            None
        };
        if let Some(key) = target_key {
            raw_candidates.push(
                dir.join("..")
                    .join("..")
                    .join("..")
                    .join("..")
                    .join("resources")
                    .join("node")
                    .join(key)
                    .join(binary_name),
            );
        }
    }

    let mut result = Vec::new();
    for candidate in raw_candidates {
        if candidate.is_file() && !result.contains(&candidate) {
            result.push(candidate);
        }
    }
    result
}

pub fn resolve_bundled_node_candidates() -> Vec<PathBuf> {
    let env_override = std::env::var_os("FLINT_NODE_BIN")
        .filter(|v| !v.is_empty())
        .or_else(|| std::env::var_os("FLINT_BUNDLED_NODE_PATH").filter(|v| !v.is_empty()))
        .map(PathBuf::from);
    let exe = std::env::current_exe().ok();
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    resolve_bundled_node_candidates_from(exe.as_deref(), Some(manifest_dir), env_override.as_deref())
}

fn node_runtime_candidates() -> Vec<(PathBuf, NodeRuntimeSource)> {
    let mut candidates: Vec<(PathBuf, NodeRuntimeSource)> = resolve_bundled_node_candidates()
        .into_iter()
        .map(|p| (p, NodeRuntimeSource::Bundled))
        .collect();

    let mut system_candidates: Vec<PathBuf> = vec![PathBuf::from("node")];
    #[cfg(target_os = "windows")]
    {
        if let Ok(pf) = std::env::var("ProgramFiles") {
            system_candidates.push(PathBuf::from(&pf).join("nodejs").join("node.exe"));
        }
        if let Ok(local) = std::env::var("LOCALAPPDATA") {
            system_candidates.push(
                PathBuf::from(&local)
                    .join("Programs")
                    .join("nodejs")
                    .join("node.exe"),
            );
        }
        if let Ok(profile) = std::env::var("USERPROFILE") {
            system_candidates.push(
                PathBuf::from(&profile)
                    .join("scoop")
                    .join("shims")
                    .join("node.exe"),
            );
        }
    }

    for path in system_candidates {
        if !candidates.iter().any(|(existing, _)| existing == &path) {
            candidates.push((path, NodeRuntimeSource::System));
        }
    }
    candidates
}

#[cfg(test)]
fn select_node_runtime_from_candidates<F>(
    candidates: Vec<(PathBuf, NodeRuntimeSource)>,
    mut probe_version: F,
) -> Option<NodeRuntimeProbe>
where
    F: FnMut(&Path) -> Option<String>,
{
    let mut best_old: Option<NodeRuntimeProbe> = None;
    for (candidate, source) in candidates {
        let Some(version) = probe_version(&candidate) else {
            continue;
        };
        let Some(major) = parse_node_major(&version) else {
            continue;
        };
        let probe = NodeRuntimeProbe {
            command: candidate,
            version,
            major,
            source,
        };
        if probe.major >= SLIPWING_MIN_NODE_MAJOR {
            return Some(probe);
        }
        if best_old.as_ref().is_none_or(|prev| probe.major > prev.major) {
            best_old = Some(probe);
        }
    }
    best_old
}

pub async fn probe_node_runtime() -> Option<NodeRuntimeProbe> {
    let candidates = node_runtime_candidates();
    let deadline = Instant::now() + PROBE_BUDGET;
    let mut best_old: Option<NodeRuntimeProbe> = None;
    for (candidate, source) in candidates {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            break;
        }
        let mut cmd = process_manager::create_command(&candidate);
        cmd.arg("-v");
        let output = run_command_with_timeout(cmd, remaining).await;
        if let Ok(out) = output {
            if out.status.success() {
                let version = String::from_utf8_lossy(&out.stdout).trim().to_string();
                if let Some(major) = parse_node_major(&version) {
                    let probe = NodeRuntimeProbe {
                        command: candidate,
                        version,
                        major,
                        source,
                    };
                    if probe.major >= SLIPWING_MIN_NODE_MAJOR {
                        return Some(probe);
                    }
                    if best_old.as_ref().is_none_or(|prev| probe.major > prev.major) {
                        best_old = Some(probe);
                    }
                }
            }
        }
    }
    best_old
}

fn build_slipwing_acp_server(
    node_cmd: &Path,
    workflow_js: &Path,
    data_dir: &Path,
    extra_browser_env: &[(String, String)],
) -> AcpExtraStdioMcpServer {
    let mut acp_env = vec![(
        "AGENT_DESKTOP_HOME".to_string(),
        data_dir.to_string_lossy().to_string(),
    )];
    acp_env.extend(extra_browser_env.iter().cloned());
    AcpExtraStdioMcpServer {
        name: SLIPWING_MCP_SERVER_NAME.to_string(),
        command: node_cmd.to_path_buf(),
        args: vec![workflow_js.to_string_lossy().to_string(), "mcp".to_string()],
        env: acp_env,
    }
}

fn build_slipwing_mcp_entry(
    node_cmd: &Path,
    workflow_js: &Path,
    data_dir: &Path,
    extra_browser_env: &[(String, String)],
) -> Map<String, Value> {
    let mut env_obj = Map::new();
    env_obj.insert(
        "AGENT_DESKTOP_HOME".to_string(),
        Value::String(data_dir.to_string_lossy().into_owned()),
    );
    for (key, value) in extra_browser_env {
        env_obj.insert(key.clone(), Value::String(value.clone()));
    }

    let mut entry = Map::new();
    entry.insert(
        "name".to_string(),
        Value::String(SLIPWING_MCP_SERVER_NAME.to_string()),
    );
    entry.insert("type".to_string(), Value::String("stdio".to_string()));
    entry.insert(
        "command".to_string(),
        Value::String(node_cmd.to_string_lossy().into_owned()),
    );
    entry.insert(
        "args".to_string(),
        json!([workflow_js.to_string_lossy().into_owned(), "mcp"]),
    );
    entry.insert("env".to_string(), Value::Object(env_obj));
    entry.insert("inheritParentEnvironment".to_string(), Value::Bool(true));
    entry.insert("enabled".to_string(), Value::Bool(true));
    entry.insert("autoStart".to_string(), Value::Bool(true));
    entry.insert(
        "timeouts".to_string(),
        json!({
            "startupMs": 30_000,
            "catalogMs": 20_000,
        }),
    );
    entry
}

#[derive(Clone, Copy)]
enum Preference {
    Mode,
    Browser,
}

impl Preference {
    fn key(self) -> &'static str {
        match self {
            Self::Mode => "mode",
            Self::Browser => "browser",
        }
    }

    fn accepts(self, value: &str) -> bool {
        match self {
            Self::Mode => SLIPWING_VALID_MODES.contains(&value),
            Self::Browser => SLIPWING_VALID_BROWSERS.contains(&value),
        }
    }

    // NDJSON has a string error channel. Older clients still take their error
    // path; new ones can distinguish validation, persistence and apply failure.
    fn failure(self, value: &str, phase: &str, cause: String) -> String {
        let key = self.key();
        let config_saved = phase == "apply_failed";
        let message = if config_saved {
            format!("Flint configuration saved, but Slipwing could not apply the {key} preference")
        } else {
            format!("Flint did not save the Slipwing {key} preference")
        };
        json!({
            "code": format!("slipwing_{key}_pref_{phase}"), "message": message, (key): value,
            "configSaved": config_saved, "runtimeApplied": false, "retryable": phase != "invalid",
            "cause": cause
        })
        .to_string()
    }
}

fn cli_diagnostic(out: &Output) -> String {
    let error = serde_json::from_slice::<Value>(&out.stdout)
        .ok()
        .and_then(|reply| {
            let error = reply.get("error")?;
            error
                .get("message")
                .and_then(Value::as_str)
                .or_else(|| error.as_str())
                .map(str::to_owned)
        })
        .filter(|text| !text.trim().is_empty());
    let stderr = String::from_utf8_lossy(&out.stderr);
    let stdout = String::from_utf8_lossy(&out.stdout);
    error
        .as_deref()
        .unwrap_or_else(|| {
            if stderr.trim().is_empty() {
                stdout.trim()
            } else {
                stderr.trim()
            }
        })
        .chars()
        .take(2048)
        .collect()
}

/// A successful process exit alone is not a workflow acknowledgement (and
/// stdout from a failed process must never be treated as one).
fn workflow_receipt(command: &str, out: &Output) -> Result<Value, String> {
    if !out.status.success() {
        return Err(format!(
            "Slipwing {command} failed ({}): {}",
            out.status,
            cli_diagnostic(out)
        ));
    }
    let reply: Value = serde_json::from_slice(&out.stdout)
        .map_err(|e| format!("Invalid Slipwing {command} JSON: {e}"))?;
    if reply
        .get("ok")
        .or_else(|| reply.get("success"))
        .and_then(Value::as_bool)
        != Some(true)
    {
        return Err(format!(
            "Slipwing {command} was not acknowledged: {}",
            cli_diagnostic(out)
        ));
    }
    Ok(reply)
}

// The same command preparation/execution path is used for mode, browser and
// route changes. Tests exercise real child processes, not synthetic success branches.
type WorkflowCommand = fn(&Path, &Path, &[String]) -> Result<Command, String>;

fn workflow_command(node: &Path, workflow: &Path, args: &[String]) -> Result<Command, String> {
    let mut cmd = process_manager::create_command(node);
    cmd.arg(workflow).args(args);
    Ok(cmd)
}

/// The browser a connect call targets. An explicit `--cdp` endpoint keeps the
/// historical Chrome channel; without one, the saved default browser decides.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ConnectTarget {
    Chrome,
    Edge,
}

impl ConnectTarget {
    fn as_str(self) -> &'static str {
        match self {
            Self::Chrome => "chrome",
            Self::Edge => SLIPWING_EDGE_BROWSER,
        }
    }
}

/// Host-agnostic manager for the bundled Slipwing MCP runtime.
pub struct DaemonSlipwingRuntime {
    data_dir: PathBuf,
    config_store: Arc<ConfigStore>,
    fp_runtime: Arc<DaemonFingerprintBrowserRuntime>,
    extensions_store: StdRwLock<Option<Arc<ExtensionsStore>>>,
    acp_bridge: StdRwLock<Option<Arc<DaemonAcpBridge>>>,
    root_override: Option<Option<PathBuf>>,
    workflow_command: WorkflowCommand,
    route_change: Mutex<()>,
    prefs_change: Mutex<()>,
    #[cfg(test)]
    node_override: Option<NodeRuntimeProbe>,
    /// Test-only replacement for reading Edge's DevToolsActivePort, so Edge
    /// connect flows are exercised on every host without a real Edge install.
    #[cfg(test)]
    edge_cdp_override: Option<Result<String, String>>,
}

impl DaemonSlipwingRuntime {
    pub fn new(
        data_dir: PathBuf,
        config_store: Arc<ConfigStore>,
        fp_runtime: Arc<DaemonFingerprintBrowserRuntime>,
    ) -> Self {
        Self {
            data_dir,
            config_store,
            fp_runtime,
            extensions_store: StdRwLock::new(None),
            acp_bridge: StdRwLock::new(None),
            root_override: None,
            workflow_command,
            route_change: Mutex::new(()),
            prefs_change: Mutex::new(()),
            #[cfg(test)]
            node_override: None,
            #[cfg(test)]
            edge_cdp_override: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_root_override(mut self, root: Option<PathBuf>) -> Self {
        self.root_override = Some(root);
        self
    }

    #[cfg(test)]
    pub(crate) fn with_edge_cdp_override(mut self, result: Result<String, String>) -> Self {
        self.edge_cdp_override = Some(result);
        self
    }

    pub fn attach_runtime_handles(
        &self,
        extensions_store: Arc<ExtensionsStore>,
        acp_bridge: Arc<DaemonAcpBridge>,
    ) {
        if let Ok(mut guard) = self.extensions_store.write() {
            *guard = Some(extensions_store);
        }
        if let Ok(mut guard) = self.acp_bridge.write() {
            *guard = Some(acp_bridge);
        }
    }

    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    fn extensions_store(&self) -> Option<Arc<ExtensionsStore>> {
        self.extensions_store
            .read()
            .ok()
            .and_then(|guard| guard.clone())
    }

    fn acp_bridge(&self) -> Option<Arc<DaemonAcpBridge>> {
        self.acp_bridge.read().ok().and_then(|guard| guard.clone())
    }

    async fn resolve_root(&self) -> Option<PathBuf> {
        if let Some(override_root) = &self.root_override {
            return override_root.clone();
        }
        tokio::task::spawn_blocking(resolve_slipwing_root)
            .await
            .ok()
            .flatten()
    }

    async fn probe_node(&self) -> Option<NodeRuntimeProbe> {
        #[cfg(test)]
        if let Some(node) = &self.node_override {
            return Some(node.clone());
        }
        probe_node_runtime().await
    }

    async fn prepare_workflow(&self, args: &[&str]) -> Result<Command, String> {
        let root = self
            .resolve_root()
            .await
            .ok_or("Bundled Slipwing resources not found")?;
        let node = self.probe_node().await.ok_or("Node.js runtime not found")?;
        if node.major < SLIPWING_MIN_NODE_MAJOR {
            return Err(format!(
                "Node.js {SLIPWING_MIN_NODE_MAJOR}+ required, found {}",
                node.version
            ));
        }
        let prepare = self.workflow_command;
        let args: Vec<_> = args.iter().map(|s| (*s).to_owned()).collect();
        let mut cmd = tokio::task::spawn_blocking(move || {
            prepare(&node.command, &root.join("bin").join("workflow.js"), &args)
        })
        .await
        .map_err(|e| format!("Join Slipwing command preparation: {e}"))??;
        // Let workflow.js initialize a private state directory with its own ACLs.
        cmd.env("AGENT_DESKTOP_HOME", &self.data_dir);
        // The Wisp engine is opt-in environment: hand the daemon's choice to the CLI
        // (invalid addresses are refused by workflow.js when they are used, not here).
        for key in ["FLINT_WISP_BIDI_URL", "FLINT_WISP_ENGINE", "FLINT_WISP_IDLE_TIMEOUT_MS"] {
            if let Some(value) = std::env::var_os(key) {
                cmd.env(key, value);
            }
        }
        Ok(cmd)
    }

    async fn load_ai_settings(&self) -> SlipwingAiSettings {
        let mut settings = SlipwingAiSettings::default();
        let Ok(ai_cfg) = self.config_store.get_path(Some("ai")).await else {
            return settings;
        };
        if let Some(v) = ai_cfg
            .get("computer_use_enabled")
            .or_else(|| ai_cfg.get("computerUseEnabled"))
            .and_then(Value::as_bool)
        {
            settings.computer_use_enabled = v;
        }
        if let Some(v) = ai_cfg
            .get("computer_use_engine")
            .or_else(|| ai_cfg.get("computerUseEngine"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            settings.computer_use_engine = v.to_string();
        }
        if let Some(v) = ai_cfg
            .get("slipwing_default_mode")
            .or_else(|| ai_cfg.get("slipwingDefaultMode"))
            .and_then(Value::as_str)
            .filter(|m| SLIPWING_VALID_MODES.contains(m))
        {
            settings.slipwing_default_mode = v.to_string();
        }
        if let Some(v) = ai_cfg
            .get("slipwing_default_browser")
            .or_else(|| ai_cfg.get("slipwingDefaultBrowser"))
            .and_then(Value::as_str)
            .filter(|b| SLIPWING_VALID_BROWSERS.contains(b))
        {
            settings.slipwing_default_browser = v.to_string();
        }
        if let Some(v) = ai_cfg
            .get("slipwing_share_with_acp")
            .or_else(|| ai_cfg.get("slipwingShareWithAcp"))
            .and_then(Value::as_bool)
        {
            settings.slipwing_share_with_acp = v;
        }
        settings
    }

    /// The browser preference that actually applies: Slipwing's own
    /// preferences.json wins, then the Flint AI config default.
    async fn effective_default_browser(&self) -> String {
        let dir = self.data_dir.clone();
        let saved = tokio::task::spawn_blocking(move || read_slipwing_pref(&dir, "browser"))
            .await
            .ok()
            .flatten()
            .filter(|b| SLIPWING_VALID_BROWSERS.contains(&b.as_str()));
        match saved {
            Some(browser) => browser,
            None => self.load_ai_settings().await.slipwing_default_browser,
        }
    }

    /// Resolves Edge's browser WebSocket endpoint from its DevToolsActivePort
    /// file. Tests inject the answer via `with_edge_cdp_override`.
    async fn resolve_edge_cdp_url(&self) -> Result<String, String> {
        #[cfg(test)]
        if let Some(override_result) = &self.edge_cdp_override {
            return override_result.clone();
        }
        #[cfg(all(target_os = "windows", not(test)))]
        {
            let local = std::env::var("LOCALAPPDATA")
                .map_err(|_| EDGE_REMOTE_DEBUGGING_GUIDE.to_string())?;
            let url = tokio::task::spawn_blocking(move || edge_cdp_url_from_local_app_data(&local))
                .await
                .map_err(|e| format!("Probe Edge DevToolsActivePort: {e}"))??;
            return Ok(url);
        }
        #[cfg(not(all(target_os = "windows", not(test))))]
        {
            Err(EDGE_REMOTE_DEBUGGING_GUIDE.to_string())
        }
    }

    async fn probe_browser_connection(
        &self,
        root: Option<&Path>,
        just_connected: Option<&ConnectedRoute<'_>>,
    ) -> SlipwingBrowserConnectionStatus {
        let data_dir = self.data_dir.clone();
        let saved_route = tokio::task::spawn_blocking(move || read_saved_web_route(&data_dir))
            .await
            .ok()
            .flatten();

        let (chrome_probe, edge_probe) =
            tokio::join!(probe_local_chrome_environment(), probe_local_edge_environment());
        let (chrome_installed, chrome_running, remote_debugging_ready) = chrome_probe;
        let (edge_installed, edge_running, edge_remote_debugging_ready) = edge_probe;

        let Some(route) = saved_route else {
            return SlipwingBrowserConnectionStatus {
                chrome_installed,
                chrome_running,
                remote_debugging_ready,
                edge_installed,
                edge_running,
                edge_remote_debugging_ready,
                ..Default::default()
            };
        };

        let connected_browser = route_browser_kind(&route);
        let mut status = SlipwingBrowserConnectionStatus {
            status: "stale".to_string(),
            connected: false,
            route_saved: true,
            session: Some(route.session.clone()),
            cdp_url: route.cdp_url.clone(),
            bidi_url: route.bidi_url.clone(),
            tabs: None,
            chrome_installed,
            chrome_running,
            remote_debugging_ready,
            edge_installed,
            edge_running,
            edge_remote_debugging_ready,
            connected_browser: connected_browser.clone(),
            ..Default::default()
        };

        // The connect CLI just enumerated tabs and saved its route. Verify
        // that route, rather than spending another pair of probe deadlines or
        // accidentally contacting a different, concurrently changed session.
        if let Some(receipt) = just_connected {
            let endpoint_matches = route.cdp_url.as_deref() == receipt.cdp_url
                || (receipt.cdp_url.is_some() && route.bidi_url.as_deref() == receipt.cdp_url);
            if route.session == SLIPWING_WEB_SESSION && endpoint_matches {
                status.status = "connected".to_string();
                status.connected = true;
                status.tabs = Some(receipt.tabs);
            }
            return status;
        }

        // A Wisp route has no agent-browser session to enumerate; perform a
        // lightweight loopback TCP probe (proxy-free, never opening BiDi
        // `session.new`) so live Camoufox engines are reported as `connected`
        // instead of unconditionally stuck on `stale`.
        if connected_browser.as_deref() == Some("wisp") {
            if let Some(bidi_url) = route.bidi_url.as_deref() {
                if probe_wisp_bidi_reachable(bidi_url, Duration::from_millis(300)).await {
                    status.status = "connected".to_string();
                    status.connected = true;
                }
            }
            return status;
        }

        if !is_safe_slipwing_session_id(&route.session) {
            status.error = Some("Invalid Slipwing browser session identifier".to_string());
            return status;
        }

        #[cfg(all(target_os = "windows", not(test)))]
        if let Some(ab) = root.and_then(agent_browser_binary) {
            let mut list_cmd = process_manager::create_command(&ab);
            list_cmd.args(["--json", "session", "list"]);
            if let Ok(out) = run_command_with_timeout(list_cmd, Duration::from_secs(3)).await {
                let stdout = String::from_utf8_lossy(&out.stdout);
                if parse_session_list_contains(&stdout, &route.session) {
                    let mut tab_cmd = process_manager::create_command(&ab);
                    // Never race session shutdown into a fresh headless launch.
                    tab_cmd.args(["--session", &route.session]);
                    if let Some(cdp) = route.cdp_url.as_deref().and_then(|s| validate_loopback_cdp_url(s).ok()) {
                        tab_cmd.args(["--cdp", &cdp]);
                    } else if route.auto_connect {
                        tab_cmd.arg("--auto-connect");
                    } else { return status; }
                    let is_user_takeover = route.auto_connect || route.cdp_url.is_some();
                    let idle_ms = resolve_probe_idle_timeout_ms(is_user_takeover);
                    tab_cmd.env("AGENT_BROWSER_IDLE_TIMEOUT_MS", idle_ms).args(["--json", "tab", "list"]);
                    if let Ok(tab_out) =
                        run_command_with_timeout(tab_cmd, Duration::from_secs(3)).await
                    {
                        let tab_stdout = String::from_utf8_lossy(&tab_out.stdout);
                        if let Some(count) = parse_tab_list_count(&tab_stdout) {
                            status.connected = true;
                            status.status = "connected".to_string();
                            status.tabs = Some(count);
                        }
                    }
                }
            }
        }
        #[cfg(not(all(target_os = "windows", not(test))))]
        let _ = root;

        status
    }

    pub async fn is_computer_use_enabled(&self) -> bool {
        self.load_ai_settings().await.computer_use_enabled
    }

    pub async fn get_status(&self) -> SlipwingStatusPayload {
        self.status_with_receipt(None).await
    }

    async fn status_with_receipt(
        &self,
        receipt: Option<&ConnectedRoute<'_>>,
    ) -> SlipwingStatusPayload {
        let ai = self.load_ai_settings().await;
        let supported = cfg!(target_os = "windows");
        let root = self.resolve_root().await;
        let bundled = root.is_some();
        let bundle_root = root.clone();
        let bundle_version = tokio::task::spawn_blocking(move || {
            bundle_root.as_deref().and_then(read_bundle_version)
        })
        .await
        .ok()
        .flatten();
        let data_dir = self.data_dir.to_string_lossy().to_string();

        let node = self.probe_node().await;
        let node_available = node.is_some();
        let node_supported = node
            .as_ref()
            .map(|n| n.major >= SLIPWING_MIN_NODE_MAJOR)
            .unwrap_or(false);
        let node_version = node.as_ref().map(|n| n.version.clone());
        let node_source = node.as_ref().map(|n| n.source.as_str().to_string());

        let (running, status, tool_count, error) = if let Some(ext) = self.extensions_store() {
            match ext
                .get_mcp_server_runtime_snapshot(SLIPWING_MCP_SERVER_ID)
                .await
            {
                Some((ref s, _, tool_count, true)) if s == "Connected" || s == "Healthy" => {
                    (true, "running".to_string(), tool_count, None)
                }
                Some((ref s, _, _, _)) if s == "Starting" => {
                    (false, "starting".to_string(), 0, None)
                }
                Some((ref s, msg, _, _)) if s == "Failed" || s == "Reconnecting" => {
                    (false, "error".to_string(), 0, msg)
                }
                _ => (false, "stopped".to_string(), 0, None),
            }
        } else {
            (false, "stopped".to_string(), 0, None)
        };

        let default_mode = ai.slipwing_default_mode;
        let default_browser = self.effective_default_browser().await;
        let browser_connection = self
            .probe_browser_connection(root.as_deref(), receipt)
            .await;

        SlipwingStatusPayload {
            supported,
            engine: if supported {
                ai.computer_use_engine
            } else {
                "native".to_string()
            },
            bundled,
            bundle_version,
            node_available,
            node_supported,
            node_version,
            node_source,
            running,
            status,
            tool_count,
            default_mode,
            default_browser,
            share_with_acp: ai.slipwing_share_with_acp,
            data_dir,
            error,
            browser_connection,
            preference_outcome: None,
        }
    }

    pub async fn sync_runtime(
        &self,
        restart: bool,
        events: &DaemonEventBus,
    ) -> Result<SlipwingStatusPayload, String> {
        let ai = self.load_ai_settings().await;
        let supported = cfg!(target_os = "windows");
        let want_active = supported
            && ai.computer_use_enabled
            && ai.computer_use_engine.eq_ignore_ascii_case("slipwing");

        let ext = self.extensions_store();
        let acp = self.acp_bridge();

        #[cfg(windows)]
        if restart || !want_active { flint_kernel::browser_guard::retire_runtime(); }
        if !want_active {
            if let Some(ext_store) = ext.as_ref() {
                ext_store
                    .remove_ephemeral_mcp_server(SLIPWING_MCP_SERVER_ID, events)
                    .await;
            }
            if let Some(acp_bridge) = acp.as_ref() {
                acp_bridge.set_extra_stdio_mcp_servers(Vec::new()).await;
            }
            return Ok(self.get_status().await);
        }

        let Some(root) = self.resolve_root().await else {
            if let Some(acp_bridge) = acp.as_ref() {
                acp_bridge.set_extra_stdio_mcp_servers(Vec::new()).await;
            }
            return Ok(self.get_status().await);
        };

        let workflow_js = root.join("bin").join("workflow.js");
        let data_dir = self.data_dir.clone();
        // Ensure Slipwing's state directory uses a private protected DACL on Windows
        // (and heals directories previously created with inherited ACEs such as
        // CodexSandboxUsers from AppData\Roaming).
        let init_root = root.clone();
        let init_dir = data_dir.clone();
        let _ = tokio::task::spawn_blocking(move || {
            ensure_private_slipwing_state_dir(&init_root, &init_dir);
        })
        .await;

        let Some(node) = self.probe_node().await else {
            if let Some(acp_bridge) = acp.as_ref() {
                acp_bridge.set_extra_stdio_mcp_servers(Vec::new()).await;
            }
            return Ok(self.get_status().await);
        };

        if node.major < SLIPWING_MIN_NODE_MAJOR {
            if let Some(acp_bridge) = acp.as_ref() {
                acp_bridge.set_extra_stdio_mcp_servers(Vec::new()).await;
            }
            return Ok(self.get_status().await);
        }

        let mut extra_browser_env = self.fp_runtime.resolve_slipwing_env().await;
        extra_browser_env.push(("SLIPWING_GUARD".into(), std::env::current_exe()
            .map_err(|e| e.to_string())?.to_string_lossy().into_owned()));
        extra_browser_env.push(("SLIPWING_OWNER_PID".into(), std::process::id().to_string()));
        #[cfg(windows)]
        extra_browser_env.push(flint_kernel::browser_guard::runtime_epoch().map_err(|e| e.to_string())?);

        // Sync ACP extra MCP servers first so new ACP sessions see Slipwing immediately.
        if let Some(acp_bridge) = acp.as_ref() {
            if ai.slipwing_share_with_acp {
                acp_bridge
                    .set_extra_stdio_mcp_servers(vec![build_slipwing_acp_server(
                        &node.command,
                        &workflow_js,
                        &data_dir,
                        &extra_browser_env,
                    )])
                    .await;
            } else {
                acp_bridge.set_extra_stdio_mcp_servers(Vec::new()).await;
            }
        }

        if let Some(ext_store) = ext.as_ref() {
            let existing = ext_store
                .get_mcp_server_runtime_snapshot(SLIPWING_MCP_SERVER_ID)
                .await;
            let already_healthy = existing
                .as_ref()
                .is_some_and(|(s, _, _, alive)| *alive && (s == "Connected" || s == "Healthy"));

            if restart || (!already_healthy && existing.is_some()) {
                ext_store
                    .remove_ephemeral_mcp_server(SLIPWING_MCP_SERVER_ID, events)
                    .await;
            }

            if restart || !already_healthy {
                let entry = build_slipwing_mcp_entry(
                    &node.command,
                    &workflow_js,
                    &data_dir,
                    &extra_browser_env,
                );
                if let Err(err) = ext_store
                    .add_ephemeral_mcp_server(SLIPWING_MCP_SERVER_ID, entry, events)
                    .await
                {
                    warn!("Failed to start managed Slipwing MCP server: {}", err);
                    let mut status = self.get_status().await;
                    status.error = Some(err);
                    return Ok(status);
                }
                info!(
                    "Started managed Slipwing MCP server (Node {}, source={})",
                    node.version,
                    node.source.as_str()
                );
            }
        }

        Ok(self.get_status().await)
    }

    pub async fn set_default_mode(
        &self,
        mode: &str,
        events: &DaemonEventBus,
    ) -> Result<SlipwingStatusPayload, String> {
        self.set_preference(Preference::Mode, mode, events).await
    }

    pub async fn set_default_browser(
        &self,
        browser: &str,
        events: &DaemonEventBus,
    ) -> Result<SlipwingStatusPayload, String> {
        self.set_preference(Preference::Browser, browser, events)
            .await
    }

    async fn set_preference(
        &self,
        pref: Preference,
        value: &str,
        events: &DaemonEventBus,
    ) -> Result<SlipwingStatusPayload, String> {
        let outcome = self
            .save_and_apply(pref, value, events, PREFS_BUDGET)
            .await?;
        let mut status = self.get_status().await;
        status.preference_outcome = Some(outcome);
        Ok(status)
    }

    async fn save_and_apply(
        &self,
        pref: Preference,
        value: &str,
        events: &DaemonEventBus,
        budget: Duration,
    ) -> Result<SlipwingPreferenceOutcome, String> {
        let key = pref.key();
        if !pref.accepts(value) {
            return Err(pref.failure(
                value,
                "invalid",
                format!("Unsupported Slipwing {key}: {value}"),
            ));
        }
        // prefs set is a read-modify-write of one preferences.json, shared by
        // mode and browser. Serialize both phases, including retries.
        let _guard = self.prefs_change.lock().await;
        self.config_store
            .set_path(&format!("ai.slipwing_default_{key}"), json!(value), events)
            .await
            .map_err(|cause| pref.failure(value, "save_failed", cause))?;

        // Do not renew the apply budget after probing Node or preparing the
        // command. A zero exit alone is not evidence that the pref was applied.
        let apply = async {
            let assignment = format!("{key}={value}");
            let cmd = self
                .prepare_workflow(&["prefs", "set", &assignment, "--always"])
                .await?;
            let out = run_command_with_timeout(cmd, budget)
                .await
                .map_err(|e| format!("Run Slipwing prefs set: {e}"))?;
            workflow_receipt("prefs set", &out)?;
            let data = self.data_dir.clone();
            let applied = tokio::task::spawn_blocking(move || read_slipwing_pref(&data, key))
                .await
                .map_err(|e| format!("Read Slipwing preferences: {e}"))?;
            if applied.as_deref() != Some(value) {
                return Err(format!(
                    "Slipwing prefs set did not persist the requested {key}"
                ));
            }
            Ok(())
        };
        timeout(budget, apply)
            .await
            .unwrap_or_else(|_| {
                Err(format!(
                    "Slipwing preference apply timed out after {} ms",
                    budget.as_millis()
                ))
            })
            .map_err(|cause| pref.failure(value, "apply_failed", cause))?;
        Ok(SlipwingPreferenceOutcome {
            config_saved: true,
            runtime_applied: true,
            retryable: false,
        })
    }

    pub async fn connect_browser(
        &self,
        cdp_url: Option<&str>,
        browser: Option<&str>,
        set_as_default: bool,
        events: &DaemonEventBus,
    ) -> Result<SlipwingStatusPayload, String> {
        self.connect_with_budget(cdp_url, browser, set_as_default, events, CONNECT_BUDGET)
            .await
    }

    async fn connect_with_budget(
        &self,
        cdp_url: Option<&str>,
        browser: Option<&str>,
        set_as_default: bool,
        events: &DaemonEventBus,
        budget: Duration,
    ) -> Result<SlipwingStatusPayload, String> {
        let explicit_browser = match browser.map(str::trim).filter(|s| !s.is_empty()) {
            Some("chrome") => Some(ConnectTarget::Chrome),
            Some("edge") => Some(ConnectTarget::Edge),
            Some(other) => return Err(format!("Unsupported Slipwing browser target: {other}")),
            None => None,
        };
        let validated_cdp_url = match cdp_url.map(str::trim).filter(|s| !s.is_empty()) {
            Some(raw) => Some(validate_loopback_cdp_url(raw)?),
            None => None,
        };
        // One deadline, starting before lock acquisition. In particular, a
        // slow approval cannot be followed by fresh prefs and status budgets.
        timeout(budget, async {
            let _route = self.route_change.lock().await;
            // An explicit endpoint always wins; otherwise the saved default
            // browser decides whether this connects Chrome or Edge.
            // An explicit browser wins over the saved default; an explicit
            // endpoint always wins for the address. A bare Chrome connect
            // passes `--browser chrome` so the CLI never falls back to a
            // stale saved Wisp route (or FLINT_WISP_BIDI_URL). An explicit
            // endpoint keeps no `--browser` flag, so a `/session` BiDi
            // endpoint still selects the Wisp engine.
            let (resolved_cdp_url, target) = match (explicit_browser, validated_cdp_url) {
                (Some(ConnectTarget::Edge), None) => {
                    let url = self.resolve_edge_cdp_url().await?;
                    (Some(url), ConnectTarget::Edge)
                }
                (Some(target), Some(url)) => (Some(url), target),
                (Some(target), None) => (None, target),
                (None, Some(url)) => (Some(url), ConnectTarget::Chrome),
                (None, None) => {
                    if self.effective_default_browser().await == SLIPWING_EDGE_BROWSER {
                        let url = self.resolve_edge_cdp_url().await?;
                        (Some(url), ConnectTarget::Edge)
                    } else {
                        (None, ConnectTarget::Chrome)
                    }
                }
            };
            let args = build_connect_cli_args(
                explicit_browser.map(ConnectTarget::as_str),
                target.as_str(),
                resolved_cdp_url.as_deref(),
            )?;
            let arg_refs: Vec<&str> = args.iter().map(String::as_str).collect();
            let cmd = self.prepare_workflow(&arg_refs).await?;
            let out = run_command_with_timeout(cmd, budget).await?;
            let receipt = workflow_receipt("connect", &out)?;
            let data = &receipt["data"];
            let tabs = data["tabs"].as_u64().and_then(|n| usize::try_from(n).ok());
            if data["connected"].as_bool() != Some(true)
                || data["session"].as_str() != Some(SLIPWING_WEB_SESSION) {
                return Err("Slipwing did not confirm the requested browser session".into());
            }
            let verified = ConnectedRoute {
                cdp_url: resolved_cdp_url.as_deref(),
                tabs: tabs.ok_or("Slipwing did not return a tab count")?,
            };
            let mut status = self.status_with_receipt(Some(&verified)).await;
            if !status.browser_connection.connected {
                return Err("Slipwing did not save the requested browser route".into());
            }
            if set_as_default {
                let browser = target.as_str();
                let outcome = self.save_and_apply(Preference::Browser, browser, events, PREFS_BUDGET).await?;
                status.default_browser = browser.into();
                status.preference_outcome = Some(outcome);
            }
            Ok(status)
        }).await.map_err(|_| format!(
            "Slipwing browser connection timed out after {} ms; check the saved route before retrying",
            budget.as_millis()
        ))?
    }

    async fn run_disconnect(&self) -> Result<bool, String> {
        let cmd = self.prepare_workflow(&["disconnect"]).await?;
        let out = run_command_with_timeout(cmd, DISCONNECT_BUDGET).await?;
        let reply = workflow_receipt("disconnect", &out)?;
        let data = &reply["data"];
        if data["connected"].as_bool() != Some(false) {
            return Err("Slipwing did not confirm disconnect".to_owned());
        }
        // Only an explicit boolean receipt counts. connected:false is
        // about routing, and says nothing about the underlying CDP session.
        Ok(
            match (data.get("connectionReleased"), data.get("released")) {
                (Some(v), None) | (None, Some(v)) => v.as_bool() == Some(true),
                (Some(a), Some(b)) => a.as_bool() == Some(true) && b.as_bool() == Some(true),
                (None, None) => false,
            },
        )
    }

    pub async fn disconnect_browser(
        &self,
        events: &DaemonEventBus,
    ) -> Result<SlipwingStatusPayload, String> {
        let _route = self.route_change.lock().await;
        // Leave the saved route for workflow.js. The current bundle only
        // forgets it; a later bundle can use it to safely release its connection.
        // Never close Chrome, Edge, or kill a potentially shared browser daemon.
        let prior_route = {
            let dir = self.data_dir.clone();
            tokio::task::spawn_blocking(move || {
                read_saved_web_route(&dir).and_then(|route| route_browser_kind(&route))
            })
            .await
            .ok()
            .flatten()
        };
        let release = self.run_disconnect().await;

        let failure = |message: String, forgotten: bool| {
            json!({
                "code": "slipwing_browser_forget_failed", "message": message,
                "routeForgotten": forgotten, "connectionReleased": false, "retryable": true
            })
            .to_string()
        };
        // Check the directory entry, not whether a route can be parsed. Even
        // on CLI failure the route might already be gone; report that partial result.
        let forgotten = match tokio::fs::symlink_metadata(web_route_file(&self.data_dir)).await {
            Ok(_) => false,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => true,
            Err(e) => return Err(failure(format!("Check Slipwing route: {e}"), false)),
        };
        let released = release.map_err(|message| failure(message, forgotten))?;
        if !forgotten {
            return Err(failure(
                "Slipwing disconnect left the saved route in place".into(),
                false,
            ));
        }
        let mut status = self.get_status().await;
        if matches!(status.default_browser.as_str(), "chrome" | "edge") {
            let outcome = self
                .save_and_apply(Preference::Browser, "clean", events, PREFS_BUDGET)
                .await
                .map_err(|cause| {
                    // The route was already forgotten even if resetting the pref failed.
                    let mut err: Value = serde_json::from_str(&cause)
                        .unwrap_or_else(|_| json!({ "message": cause }));
                    err["routeForgotten"] = json!(true);
                    err["connectionReleased"] = json!(released);
                    err.to_string()
                })?;
            status.default_browser = "clean".into();
            status.preference_outcome = Some(outcome);
        }
        status.browser_connection.route_forgotten = Some(true);
        status.browser_connection.connection_released = Some(released);
        if !released {
            let browser_label = match prior_route.as_deref() {
                Some(SLIPWING_EDGE_BROWSER) => "Edge",
                Some("wisp") => "the Wisp engine",
                _ => "Chrome",
            };
            status.browser_connection.disconnect_note =
                Some(format!("Saved route removed. Slipwing did not confirm release of the browser connection; {browser_label} was left open."));
        }
        Ok(status)
    }

    pub fn open_data_dir(&self) -> Result<String, String> {
        std::fs::create_dir_all(&self.data_dir)
            .map_err(|err| format!("Failed to create Slipwing data dir: {err}"))?;
        let path_str = self.data_dir.to_string_lossy().to_string();

        #[cfg(all(target_os = "windows", not(test)))]
        {
            process_manager::create_command("explorer")
                .arg(&self.data_dir)
                .spawn()
                .map_err(|e| e.to_string())?;
        }

        Ok(path_str)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::FlintStorageRoots;
    use std::fs;
    use uuid::Uuid;

    fn fresh_temp_dir(label: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "flint-slipwing-test-{label}-{}",
            Uuid::new_v4().simple()
        ));
        fs::create_dir_all(&dir).expect("create temp dir");
        dir
    }

    #[test]
    fn resolves_electron_packaged_slipwing_root_and_parses_bundle_json() {
        let app_root = fresh_temp_dir("electron-layout");
        let fake_exe = app_root
            .join("resources")
            .join("bin")
            .join("flint-daemon.exe");
        fs::create_dir_all(fake_exe.parent().unwrap()).unwrap();
        fs::write(&fake_exe, b"stub").unwrap();

        let slipwing_dir = app_root
            .join("resources")
            .join("resources")
            .join("slipwing");
        fs::create_dir_all(slipwing_dir.join("bin")).unwrap();
        fs::write(slipwing_dir.join("bin").join("workflow.js"), b"// stub").unwrap();
        fs::write(
            slipwing_dir.join("bundle.json"),
            r#"{"name":"Slipwing","version":"0.4.0","platform":"windows"}"#,
        )
        .unwrap();

        let resolved = resolve_slipwing_root_from(Some(&fake_exe), None, None)
            .expect("should resolve ../resources/slipwing from resources/bin/flint-daemon.exe");
        assert_eq!(resolved, slipwing_dir);
        assert_eq!(read_bundle_version(&resolved).as_deref(), Some("0.4.0"));

        let _ = fs::remove_dir_all(&app_root);
    }

    #[test]
    fn resolves_tauri_and_dev_workspace_slipwing_layouts() {
        // 1. Tauri layout: <ExeDir>/resources/slipwing
        let tauri_root = fresh_temp_dir("tauri-layout");
        let tauri_exe = tauri_root.join("flint-desktop.exe");
        fs::write(&tauri_exe, b"stub").unwrap();
        let tauri_slipwing = tauri_root.join("resources").join("slipwing");
        fs::create_dir_all(tauri_slipwing.join("bin")).unwrap();
        fs::write(tauri_slipwing.join("bin").join("workflow.js"), b"// stub").unwrap();

        let resolved_tauri = resolve_slipwing_root_from(Some(&tauri_exe), None, None)
            .expect("should resolve Tauri resources/slipwing");
        assert_eq!(resolved_tauri, tauri_slipwing);

        // 2. Dev workspace layout via CARGO_MANIFEST_DIR
        let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
        let resolved_dev = resolve_slipwing_root_from(None, Some(manifest_dir), None)
            .expect("should resolve repo src/apps/desktop/resources/slipwing");
        assert!(resolved_dev.join("bin").join("workflow.js").is_file());
        assert_eq!(read_bundle_version(&resolved_dev).as_deref(), Some("0.4.0"));

        let _ = fs::remove_dir_all(&tauri_root);
    }

    #[tokio::test]
    async fn status_reads_bundle_version_and_respects_ai_config_defaults() {
        let f = Fixture::new("status-defaults");
        let r = &f.runtime;
        assert!(r.is_computer_use_enabled().await);
        let status = r.get_status().await;
        assert!(status.bundled);
        assert_eq!(status.bundle_version.as_deref(), Some("0.4.0"));
        assert_eq!(status.default_mode, "background");
        assert!(status.share_with_acp);
        assert!(!status.running);
        assert_eq!(status.status, "stopped");
        let wire = serde_json::to_value(&status).unwrap();
        assert!(wire.get("configSaved").is_none());
        assert!(wire["browserConnection"]
            .get("connectionReleased")
            .is_none());

        let updated = r.set_default_mode("record", &f.events).await.unwrap();
        assert_eq!(updated.default_mode, "record");
        let wire = serde_json::to_value(updated).unwrap();
        assert_eq!(wire["configSaved"], true);
        assert_eq!(wire["runtimeApplied"], true);
        assert_eq!(wire["retryable"], false);
        assert_eq!(
            r.config_store
                .get_path(Some("ai.slipwing_default_mode"))
                .await
                .unwrap(),
            "record"
        );
        assert_eq!(
            read_slipwing_pref(r.data_dir(), "mode").as_deref(),
            Some("record")
        );
    }

    // Libtest also writes a banner. Forward only the helper's receipt (even on
    // nonzero exit), and let the production code interpret it and the exit code.
    fn fixture_command(exe: &Path, workflow: &Path, args: &[String]) -> Result<Command, String> {
        #[cfg(windows)]
        let mut cmd = process_manager::create_command(workflow.with_extension("cmd"));
        #[cfg(not(windows))]
        let mut cmd = {
            let mut cmd = process_manager::create_command("/bin/sh");
            cmd.args([
                "-c",
                r#""$SLIPWING_FIXTURE_EXE" "$@" >/dev/null; rc=$?; /bin/cat receipt; exit "$rc""#,
                "sh",
            ]);
            cmd
        };
        cmd.env("SLIPWING_FIXTURE_EXE", exe);
        Ok(helper_args(cmd, workflow, args))
    }

    fn helper_args(mut cmd: Command, workflow: &Path, args: &[String]) -> Command {
        cmd.current_dir(workflow.parent().unwrap())
            .args([
                "--exact",
                "slipwing_runtime::tests::workflow_child",
                "--ignored",
                "--nocapture",
                "--",
            ])
            .arg(workflow)
            .args(args);
        cmd
    }

    #[derive(Serialize, Deserialize)]
    enum PrefAction {
        Refuse(String),
        NoWrite,
        Wait,
    }

    #[derive(Serialize, Deserialize)]
    struct Workflow {
        prefs: Option<(String, PrefAction)>,
        // Whether to unlink, raw stdout (also tests invalid JSON), and exit code.
        disconnect: Option<(bool, String, i32)>,
    }

    fn receipt(data: Value) -> String {
        json!({"ok": true, "data": data}).to_string()
    }

    #[test]
    #[ignore = "child process invoked by the offline CLI fixture"]
    fn workflow_child() {
        let mut argv = std::env::args_os().skip_while(|arg| arg != "--").skip(1);
        let script = PathBuf::from(argv.next().expect("workflow path after --"));
        let plan: Workflow = serde_json::from_slice(&fs::read(&script).unwrap()).unwrap();
        let home = PathBuf::from(std::env::var_os("AGENT_DESKTOP_HOME").unwrap());
        let fixture_root = script.ancestors().nth(3).unwrap();
        assert!(
            home == fixture_root.join("state") || home.starts_with(fixture_root),
            "unexpected AGENT_DESKTOP_HOME {home:?} outside {fixture_root:?}"
        );
        let route = web_route_file(&home);
        let args: Vec<_> = argv.collect();
        let args: Vec<_> = args.iter().map(|arg| arg.to_str().unwrap()).collect();
        let mut code = 0;
        let stdout = match args.as_slice() {
            ["connect", ..] => {
                let mut cdp_url = None;
                let mut browser = None;
                let mut i = 1;
                while i < args.len() {
                    match args[i] {
                        "--cdp" => { cdp_url = args.get(i + 1).copied(); i += 2; }
                        "--browser" => { browser = args.get(i + 1).copied(); i += 2; }
                        _ => { i += 1; }
                    }
                }
                let flags = match cdp_url {
                    Some(url) => json!(["--cdp", url, "--pin-tab"]),
                    None => json!(["--auto-connect"]),
                };
                let mut route_json = json!({"session": SLIPWING_WEB_SESSION, "flags": flags});
                // Mirror web-page routeFor: only Edge records a browser field.
                if browser == Some("edge") {
                    route_json["browser"] = json!("edge");
                }
                fs::write(route, route_json.to_string()).unwrap();
                receipt(json!({"connected": true, "session": SLIPWING_WEB_SESSION, "tabs": 2}))
            }
            ["prefs", "set", assignment, "--always"] => {
                let (key, value) = assignment.split_once('=').unwrap();
                assert!(matches!(key, "mode" | "browser"));
                if let Some((expected, action)) = plan.prefs {
                    assert_eq!(expected, *assignment);
                    match action {
                        PrefAction::Refuse(message) => {
                            eprintln!("{message}");
                            code = 19;
                        }
                        PrefAction::NoWrite => {}
                        PrefAction::Wait => std::thread::sleep(Duration::from_secs(30)),
                    }
                } else {
                    fs::create_dir_all(&home).unwrap();
                    let file = home.join("preferences.json");
                    let mut prefs = if file.exists() {
                        serde_json::from_slice(&fs::read(&file).unwrap()).unwrap()
                    } else {
                        json!({"everywhere": {}})
                    };
                    prefs["everywhere"][key] = json!(value);
                    fs::write(file, prefs.to_string()).unwrap();
                }
                receipt(json!({}))
            }
            ["disconnect"] => {
                // A host that removed the saved route before calling us must fail.
                let saved: Value = serde_json::from_slice(&fs::read(&route).unwrap()).unwrap();
                assert_eq!(saved["session"], SLIPWING_WEB_SESSION);
                let (forget, stdout, status) = plan
                    .disconnect
                    .unwrap_or_else(|| (true, receipt(json!({"connected": false})), 0));
                if forget {
                    fs::remove_file(route).unwrap();
                }
                code = status;
                stdout
            }
            _ => panic!("unexpected workflow arguments: {args:?}"),
        };
        fs::write("receipt", stdout).unwrap();
        std::process::exit(code);
    }

    impl DaemonSlipwingRuntime {
        pub(crate) fn with_offline_test_fixture(mut self, dir: &Path) -> Self {
            let root = dir.join("bundle");
            fs::create_dir_all(root.join("bin")).unwrap();
            fs::write(root.join("bundle.json"), r#"{"version":"0.4.0"}"#).unwrap();
            let script = root.join("bin/workflow.js");
            let plan = Workflow {
                prefs: None,
                disconnect: None,
            };
            fs::write(&script, serde_json::to_vec(&plan).unwrap()).unwrap();
            #[cfg(windows)]
            fs::write(
                script.with_extension("cmd"),
                concat!(
                    "@echo off\r\n",
                    "\"%SLIPWING_FIXTURE_EXE%\" %* >nul\r\n",
                    "set \"rc=%errorlevel%\"\r\n",
                    "type receipt\r\n",
                    "exit /b %rc%\r\n",
                ),
            )
            .unwrap();
            self = self.with_root_override(Some(root));
            self.node_override = Some(NodeRuntimeProbe {
                command: std::env::current_exe().unwrap(),
                major: SLIPWING_MIN_NODE_MAJOR,
                version: "fixture".into(),
                source: NodeRuntimeSource::Bundled,
            });
            self.workflow_command = fixture_command;
            self
        }
    }

    struct Fixture {
        dir: PathBuf,
        script: PathBuf,
        runtime: DaemonSlipwingRuntime,
        events: DaemonEventBus,
    }

    impl Fixture {
        fn new(label: &str) -> Self {
            let dir = fresh_temp_dir(label);
            let root = dir.join("bundle");
            fs::create_dir_all(root.join("bin")).unwrap();
            fs::write(root.join("bundle.json"), r#"{"version":"0.4.0"}"#).unwrap();
            let script = root.join("bin/workflow.js");
            let config = Arc::new(ConfigStore::new(dir.join("config/app.json")));
            let roots = FlintStorageRoots::from_test_root(dir.clone());
            let fp = Arc::new(DaemonFingerprintBrowserRuntime::new(
                roots.user_data_dir,
                config.clone(),
            ));
            let mut runtime = DaemonSlipwingRuntime::new(dir.join("state"), config, fp)
                .with_root_override(Some(root));
            runtime.node_override = Some(NodeRuntimeProbe {
                command: std::env::current_exe().unwrap(),
                major: SLIPWING_MIN_NODE_MAJOR,
                version: "fixture".into(),
                source: NodeRuntimeSource::Bundled,
            });
            runtime.workflow_command = fixture_command;
            #[cfg(windows)]
            fs::write(
                script.with_extension("cmd"),
                concat!(
                    "@echo off\r\n",
                    "\"%SLIPWING_FIXTURE_EXE%\" %* >nul\r\n",
                    "set \"rc=%errorlevel%\"\r\n",
                    "type receipt\r\n",
                    "exit /b %rc%\r\n",
                ),
            )
            .unwrap();
            let fixture = Self {
                dir,
                script,
                runtime,
                events: DaemonEventBus::new(16),
            };
            fixture.workflow(None, None);
            fixture
        }

        fn workflow(
            &self,
            prefs: Option<(&str, PrefAction)>,
            disconnect: Option<(bool, String, i32)>,
        ) {
            let plan = Workflow {
                prefs: prefs.map(|(assignment, action)| (assignment.into(), action)),
                disconnect,
            };
            fs::write(&self.script, serde_json::to_vec(&plan).unwrap()).unwrap();
        }

        fn route(&self) -> PathBuf {
            web_route_file(self.runtime.data_dir())
        }

        fn seed_route(&self) {
            fs::write(
                self.route(),
                json!({"session":SLIPWING_WEB_SESSION,"flags":[]}).to_string(),
            )
            .unwrap();
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.dir);
        }
    }

    fn parse_error(raw: String) -> Value {
        serde_json::from_str(&raw)
            .unwrap_or_else(|_| panic!("expected structured error, got {raw}"))
    }

    fn assert_apply_error(error: &Value, key: &str, value: &str, cause: &str) {
        assert_eq!(error["code"], format!("slipwing_{key}_pref_apply_failed"));
        assert_eq!(error[key], value);
        assert_eq!(error["configSaved"], true);
        assert_eq!(error["runtimeApplied"], false);
        assert_eq!(error["retryable"], true);
        assert!(error["cause"].as_str().unwrap().contains(cause), "{error}");
    }

    #[tokio::test]
    async fn saved_browser_reports_retryable_exit_spawn_and_join_failures() {
        let mut f = Fixture::new("browser-failure");
        f.workflow(
            Some((
                "browser=space",
                PrefAction::Refuse("fixture preference failure".into()),
            )),
            None,
        );
        let cases: [(WorkflowCommand, &str); 3] = [
            (fixture_command, "fixture preference failure"),
            (
                |_, workflow, _| {
                    Ok(process_manager::create_command(
                        workflow.with_extension("missing"),
                    ))
                },
                "Run Slipwing prefs set",
            ),
            (
                |_, _, _| panic!("injected prepare failure"),
                "Join Slipwing command preparation",
            ),
        ];
        for (prepare, reason) in cases {
            f.runtime.workflow_command = prepare;
            let raw = f
                .runtime
                .set_default_browser("space", &f.events)
                .await
                .unwrap_err();
            assert_apply_error(&parse_error(raw), "browser", "space", reason);
            assert_eq!(
                f.runtime
                    .config_store
                    .get_path(Some("ai.slipwing_default_browser"))
                    .await
                    .unwrap(),
                "space"
            );
        }
        f.workflow(None, None);
        f.runtime.workflow_command = fixture_command;
        assert_eq!(
            f.runtime
                .set_default_browser("space", &f.events)
                .await
                .unwrap()
                .default_browser,
            "space"
        );
        assert_eq!(
            read_slipwing_pref(f.runtime.data_dir(), "browser").as_deref(),
            Some("space")
        );
    }

    #[tokio::test]
    async fn mode_apply_requires_successful_exit_and_readback_within_budget() {
        let mut f = Fixture::new("mode-failure");
        for (action, reason) in [
            (PrefAction::Refuse("refused mode".into()), "refused mode"),
            (PrefAction::NoWrite, "did not persist"),
            (PrefAction::Wait, "timed out"),
        ] {
            let budget = if matches!(action, PrefAction::Wait) {
                // The sleeper itself must be the kill_on_drop child, not a shell's child.
                f.runtime.workflow_command = |exe, workflow, args| {
                    Ok(helper_args(
                        process_manager::create_command(exe),
                        workflow,
                        args,
                    ))
                };
                Duration::from_millis(200)
            } else {
                PREFS_BUDGET
            };
            f.workflow(Some(("mode=watch", action)), None);
            let raw = f
                .runtime
                .save_and_apply(Preference::Mode, "watch", &f.events, budget)
                .await
                .unwrap_err();
            assert_apply_error(&parse_error(raw), "mode", "watch", reason);
            assert_eq!(
                f.runtime
                    .config_store
                    .get_path(Some("ai.slipwing_default_mode"))
                    .await
                    .unwrap(),
                "watch"
            );
            assert!(read_slipwing_pref(f.runtime.data_dir(), "mode").is_none());
        }
    }

    #[tokio::test]
    async fn browser_connection_lifecycle_and_default_browser_prefs_work() {
        let f = Fixture::new("browser-connect");
        let r = &f.runtime;
        let initial = r.get_status().await;
        assert_eq!(initial.default_browser, "clean");
        assert_eq!(initial.browser_connection.status, "disconnected");
        assert!(!initial.browser_connection.route_saved);

        let url = "http://127.0.0.1:9222";
        let connected = r.connect_browser(Some(url), None, true, &f.events).await.unwrap();
        assert_eq!(connected.browser_connection.status, "connected");
        assert!(connected.browser_connection.connected && connected.browser_connection.route_saved);
        assert_eq!(connected.browser_connection.tabs, Some(2));
        assert_eq!(connected.browser_connection.cdp_url.as_deref(), Some(url));
        assert_eq!(connected.default_browser, "chrome");

        let space = r.set_default_browser("space", &f.events).await.unwrap();
        assert_eq!(space.default_browser, "space");
        assert_eq!(
            r.config_store
                .get_path(Some("ai.slipwing_default_browser"))
                .await
                .unwrap(),
            "space"
        );
        r.set_default_browser("chrome", &f.events).await.unwrap();
        let disconnected = r.disconnect_browser(&f.events).await.unwrap();
        assert!(!f.route().exists());
        assert_eq!(disconnected.default_browser, "clean");
        assert_eq!(
            read_slipwing_pref(r.data_dir(), "browser").as_deref(),
            Some("clean")
        );
        assert_route_only_receipt(disconnected);
    }

    fn assert_route_only_receipt(status: SlipwingStatusPayload) {
        let wire = serde_json::to_value(status).unwrap();
        let connection = &wire["browserConnection"];
        assert_eq!(connection["status"], "disconnected");
        assert_eq!(connection["connected"], false);
        assert_eq!(connection["routeSaved"], false);
        assert_eq!(connection["routeForgotten"], true);
        assert_eq!(connection["connectionReleased"], false);
    }

    // Pin the offline route-only receipt to the bundled version it represents.
    #[tokio::test]
    async fn bundled_disconnect_only_forgets_the_route() {
        let f = Fixture::new("bundled-disconnect");
        let root =
            resolve_slipwing_root_from(None, Some(Path::new(env!("CARGO_MANIFEST_DIR"))), None)
                .unwrap();
        assert_eq!(read_bundle_version(&root).as_deref(), Some("0.4.0"));
        f.seed_route();
        assert_route_only_receipt(f.runtime.disconnect_browser(&f.events).await.unwrap());
        assert!(!f.route().exists());
    }

    #[tokio::test]
    async fn disconnect_requires_exit_json_and_absent_route_even_on_a_release_claim() {
        let f = Fixture::new("disconnect-failure");
        f.runtime
            .set_default_browser("chrome", &f.events)
            .await
            .unwrap();
        let released = receipt(json!({"connected":false,"released":true}));
        for (stdout, code, forgotten, reason) in [
            (released.clone(), 17, false, "failed"),
            (released.clone(), 17, true, "failed"),
            ("not JSON".into(), 0, true, "JSON"),
            (
                json!({"ok":false,"data":{"connected":false,"released":true}}).to_string(),
                0,
                false,
                "not acknowledged",
            ),
            (
                receipt(json!({"connected":true,"released":true})),
                0,
                false,
                "did not confirm",
            ),
            (released, 0, false, "left the saved route"),
        ] {
            f.seed_route();
            f.workflow(None, Some((forgotten, stdout, code)));
            let error = parse_error(f.runtime.disconnect_browser(&f.events).await.unwrap_err());
            assert_eq!(error["code"], "slipwing_browser_forget_failed");
            assert!(
                error["message"].as_str().unwrap().contains(reason),
                "{error}"
            );
            assert_eq!(error["routeForgotten"], forgotten);
            assert_eq!(error["connectionReleased"], false);
            assert_eq!(!f.route().exists(), forgotten);
            assert_eq!(
                read_slipwing_pref(f.runtime.data_dir(), "browser").as_deref(),
                Some("chrome")
            );
        }
    }

    #[tokio::test]
    async fn disconnect_only_reports_explicit_boolean_release() {
        let f = Fixture::new("release-receipt");
        for (data, released) in [
            (json!({"connected":false}), false),
            (json!({"connected":false,"released":false}), false),
            (
                json!({"connected":false,"connectionReleased":"true"}),
                false,
            ),
            (
                json!({"connected":false,"released":true,"connectionReleased":false}),
                false,
            ),
            (json!({"connected":false,"released":true}), true),
            (json!({"connected":false,"connectionReleased":true}), true),
        ] {
            f.seed_route();
            f.workflow(None, Some((true, receipt(data), 0)));
            let status = f.runtime.disconnect_browser(&f.events).await.unwrap();
            assert_eq!(status.browser_connection.route_forgotten, Some(true));
            assert_eq!(
                status.browser_connection.connection_released,
                Some(released)
            );
            assert!(!f.route().exists());
        }
    }

    #[tokio::test]
    async fn failed_pref_reset_preserves_the_verified_disconnect_receipt() {
        let f = Fixture::new("reset-failure");
        f.runtime
            .set_default_browser("chrome", &f.events)
            .await
            .unwrap();
        f.seed_route();
        f.workflow(
            Some(("browser=clean", PrefAction::Refuse("reset failed".into()))),
            Some((true, receipt(json!({"connected":false,"released":true})), 0)),
        );
        let error = parse_error(f.runtime.disconnect_browser(&f.events).await.unwrap_err());
        assert_apply_error(&error, "browser", "clean", "reset failed");
        assert_eq!(error["routeForgotten"], true);
        assert_eq!(error["connectionReleased"], true);
        assert!(!f.route().exists());
    }

    #[tokio::test]
    async fn connect_deadline_covers_waiting_for_route_and_post_connect_preference() {
        let f = Fixture::new("connect-deadline");
        let r = &f.runtime;
        let route_guard = r.route_change.lock().await;
        let check = |ms| r.connect_with_budget(None, None, true, &f.events, Duration::from_millis(ms));
        let err = timeout(Duration::from_secs(3), check(50))
            .await
            .expect("route lock escaped RPC deadline")
            .unwrap_err();
        assert!(err.contains("timed out after 50 ms"), "{err}");
        assert!(!f.route().exists());
        drop(route_guard);

        // The CLI finishes and saves its route, but applying the default is
        // blocked. The same deadline must end the RPC, not a new prefs timer.
        let _prefs = r.prefs_change.lock().await;
        let err = timeout(Duration::from_secs(5), check(1500))
            .await
            .expect("preference lock escaped RPC deadline")
            .unwrap_err();
        assert!(err.contains("timed out after 1500 ms"), "{err}");
        assert!(f.route().is_file());
        assert!(read_slipwing_pref(r.data_dir(), "browser").is_none());
    }

    #[test]
    fn session_and_tab_list_parsers() {
        // Parsers handle both object and string session entries
        assert!(parse_session_list_contains(
            r#"{"success":true,"data":{"sessions":[{"name":"agent-desktop-web"}]}}"#,
            SLIPWING_WEB_SESSION
        ));
        assert!(parse_session_list_contains(
            r#"{"success":true,"data":{"sessions":["agent-desktop-web"]}}"#,
            SLIPWING_WEB_SESSION
        ));
        assert!(!parse_session_list_contains(
            r#"{"success":true,"data":{"sessions":[]}}"#,
            SLIPWING_WEB_SESSION
        ));
        assert_eq!(
            parse_tab_list_count(r#"{"success":true,"data":{"tabs":[{"id":"1"},{"id":"2"}]}}"#),
            Some(2)
        );
    }

    #[test]
    fn security_validates_loopback_cdp_url_and_session_identifier() {
        for ok in [
            "http://127.0.0.1:9222",
            "http://127.0.0.2:9222",
            "http://127.255.255.254:9222",
            "http://localhost:9222/json/version",
            "http://localhost.:9222/json/version",
            "https://localhost:9222",
            "ws://127.0.0.1:9222/devtools/browser/abc",
            "wss://[::1]:9222/devtools/browser/abc",
            "ws://127.0.0.1:9333/session",
            "ws://localhost:9333/session",
            "http://[0:0:0:0:0:0:0:1]:9222",
        ] {
            assert!(validate_loopback_cdp_url(ok).is_ok(), "should allow {ok}");
        }

        for bad in [
            "--evil-flag",
            "-p",
            "http://169.254.169.254/latest/meta-data/",
            "http://10.0.0.5:9222",
            "http://example.com:9222",
            "http://127.0.0.1.evil.com:9222",
            "http://[::ffff:127.0.0.1]:9222",
            "http://[fe80::1]:9222",
            "file:///etc/passwd",
            "http://user:pass@127.0.0.1:9222",
            "http://127.0.0.1:9222 --extra",
        ] {
            assert!(validate_loopback_cdp_url(bad).is_err(), "should reject {bad}");
        }

        assert!(is_safe_slipwing_session_id(SLIPWING_WEB_SESSION));
        assert!(is_safe_slipwing_session_id("session_01.main"));
        for bad_session in ["", "-evil", "--json", "a b", "foo;bar", "a/b", "a\nb"] {
            assert!(
                !is_safe_slipwing_session_id(bad_session),
                "should reject session={bad_session:?}"
            );
        }
    }

    #[test]
    fn saved_web_route_parses_wisp_bidi_and_ignores_unsafe_addresses() {
        let dir = std::env::temp_dir().join(format!("slipwing-wisp-route-{}", std::process::id()));
        let route = web_route_file(&dir);
        std::fs::write(
            &route,
            r#"{"session":"agent-desktop-web","engine":"wisp","bidi":"ws://127.0.0.1:9333/session"}"#,
        )
        .expect("write wisp route");
        let parsed = read_saved_web_route(&dir).expect("wisp route parses");
        assert_eq!(parsed.session, SLIPWING_WEB_SESSION);
        assert_eq!(parsed.cdp_url, None);
        assert_eq!(parsed.bidi_url.as_deref(), Some("ws://127.0.0.1:9333/session"));

        std::fs::write(
            &route,
            r#"{"session":"agent-desktop-web","engine":"wisp","bidi":"ws://10.0.0.1:9333/session"}"#,
        )
        .expect("write unsafe wisp route");
        let parsed = read_saved_web_route(&dir).expect("route parses");
        assert_eq!(parsed.bidi_url, None, "a non-loopback BiDi address is never surfaced");

        std::fs::write(
            &route,
            r#"{"session":"agent-desktop-web","flags":["--cdp","http://127.0.0.1:9222"]}"#,
        )
        .expect("write cdp route");
        let parsed = read_saved_web_route(&dir).expect("cdp route parses");
        assert_eq!(parsed.cdp_url.as_deref(), Some("http://127.0.0.1:9222"));
        assert_eq!(parsed.bidi_url, None);

        let _ = std::fs::remove_file(&route);
    }

    #[test]
    fn browser_guard_probe_uses_flags_not_browser_label() {
        let dir = std::env::temp_dir().join(format!("daemon-attach-{}", std::process::id()));
        let file = web_route_file(&dir);
        for (flags, auto, cdp) in [
            (r#"["--auto-connect"]"#, true, None),
            (r#"["--cdp=http://127.0.0.1:9222"]"#, false, Some("http://127.0.0.1:9222")),
            ("[]", false, None),
        ] {
            std::fs::write(&file, format!(r#"{{"browser":"edge","flags":{flags}}}"#)).unwrap();
            let route = read_saved_web_route(&dir).unwrap();
            assert_eq!(route_browser_kind(&route).as_deref(), Some("edge"));
            assert_eq!(route.auto_connect, auto);
            assert_eq!(route.cdp_url.as_deref(), cdp);
        }
        std::fs::remove_file(file).unwrap();
    }

    #[test]
    fn parses_devtools_active_port_and_rejects_garbage() {
        assert_eq!(
            parse_devtools_active_port("9333\n/devtools/browser/abc").unwrap(),
            (9333u16, "/devtools/browser/abc".to_string())
        );
        assert_eq!(
            parse_devtools_active_port("9333\r\n/devtools/browser/abc\r\n").unwrap(),
            (9333u16, "/devtools/browser/abc".to_string())
        );
        for bad in [
            "",
            "\n",
            "not-a-port\n/devtools/browser/abc",
            "0\n/devtools/browser/abc",
            "65536\n/devtools/browser/abc",
            "9333",
            "9333\ndevtools/browser/abc",
            "9333\n/devtools/browser/a b",
        ] {
            assert!(
                parse_devtools_active_port(bad).is_err(),
                "should reject {bad:?}"
            );
        }
    }

    #[test]
    fn edge_cdp_url_resolves_loopback_ws_from_local_app_data() {
        let dir = fresh_temp_dir("edge-devtools-port");
        let port_file = edge_devtools_active_port_path(&dir);
        fs::create_dir_all(port_file.parent().unwrap()).unwrap();
        fs::write(&port_file, "9333\n/devtools/browser/abc-123\n").unwrap();
        let url = edge_cdp_url_from_local_app_data(dir.to_str().unwrap()).unwrap();
        assert_eq!(url, "ws://127.0.0.1:9333/devtools/browser/abc-123");

        let missing = fresh_temp_dir("edge-missing-port");
        let err = edge_cdp_url_from_local_app_data(missing.to_str().unwrap()).unwrap_err();
        assert!(
            err.contains("edge://inspect/#remote-debugging"),
            "guidance must be actionable: {err}"
        );
        assert!(edge_cdp_url_from_local_app_data("  ").is_err());
        let _ = fs::remove_dir_all(&dir);
        let _ = fs::remove_dir_all(&missing);
    }

    #[test]
    fn saved_web_route_exposes_the_connected_browser_kind() {
        let dir = std::env::temp_dir().join(format!("slipwing-route-kind-{}", std::process::id()));
        let route = web_route_file(&dir);
        let kind = |raw: &str| {
            fs::write(&route, raw).unwrap();
            read_saved_web_route(&dir).as_ref().and_then(route_browser_kind)
        };
        assert_eq!(
            kind(r#"{"session":"agent-desktop-web","flags":["--auto-connect"]}"#).as_deref(),
            Some("chrome")
        );
        assert_eq!(
            kind(r#"{"session":"agent-desktop-web","browser":"edge","flags":["--cdp","ws://127.0.0.1:9333/devtools/browser/e"]}"#).as_deref(),
            Some("edge")
        );
        assert_eq!(
            kind(r#"{"session":"agent-desktop-web","engine":"wisp","bidi":"ws://127.0.0.1:9333/session"}"#).as_deref(),
            Some("wisp")
        );
        assert_eq!(
            kind(r#"{"session":"agent-desktop-web","flags":["--cdp","http://127.0.0.1:9222"]}"#).as_deref(),
            None,
            "a custom CDP endpoint of unknown kind is not guessed"
        );
        let _ = fs::remove_file(&route);
    }

    #[tokio::test]
    async fn connect_targets_edge_from_the_saved_default_browser_and_records_the_route() {
        let mut f = Fixture::new("connect-edge");
        f.runtime
            .set_default_browser("edge", &f.events)
            .await
            .unwrap();
        let url = "ws://127.0.0.1:9333/devtools/browser/edge-1";
        f.runtime.edge_cdp_override = Some(Ok(url.to_string()));
        let status = f
            .runtime
            .connect_browser(None, None, true, &f.events)
            .await
            .unwrap();
        assert!(status.browser_connection.connected);
        assert_eq!(status.browser_connection.cdp_url.as_deref(), Some(url));
        assert_eq!(
            status.browser_connection.connected_browser.as_deref(),
            Some("edge")
        );
        assert_eq!(status.default_browser, "edge");
        let route: Value = serde_json::from_str(&fs::read_to_string(f.route()).unwrap()).unwrap();
        assert_eq!(route["browser"], "edge");
        assert_eq!(route["flags"], json!(["--cdp", url, "--pin-tab"]));
    }

    #[tokio::test]
    async fn connect_without_explicit_endpoint_keeps_the_chrome_route_shape() {
        let f = Fixture::new("connect-chrome-default");
        let status = f
            .runtime
            .connect_browser(None, None, false, &f.events)
            .await
            .unwrap();
        assert!(status.browser_connection.connected);
        assert_eq!(status.browser_connection.cdp_url, None);
        assert_eq!(
            status.browser_connection.connected_browser.as_deref(),
            Some("chrome")
        );
        let route: Value = serde_json::from_str(&fs::read_to_string(f.route()).unwrap()).unwrap();
        assert!(
            route.get("browser").is_none(),
            "chrome auto-connect keeps the legacy route shape: {route}"
        );
    }

    #[tokio::test]
    async fn connect_edge_without_remote_debugging_reports_actionable_guidance() {
        let mut f = Fixture::new("connect-edge-error");
        f.runtime
            .set_default_browser("edge", &f.events)
            .await
            .unwrap();
        f.runtime.edge_cdp_override = Some(Err(EDGE_REMOTE_DEBUGGING_GUIDE.to_string()));
        let err = f
            .runtime
            .connect_browser(None, None, false, &f.events)
            .await
            .unwrap_err();
        assert!(
            err.contains("edge://inspect/#remote-debugging"),
            "guidance must be actionable: {err}"
        );
        assert!(!f.route().exists());
    }

    #[tokio::test]
    async fn disconnect_resets_an_edge_default_browser_to_clean() {
        let f = Fixture::new("disconnect-edge");
        f.runtime
            .set_default_browser("edge", &f.events)
            .await
            .unwrap();
        fs::write(
            f.route(),
            json!({
                "session": SLIPWING_WEB_SESSION,
                "browser": "edge",
                "flags": ["--cdp", "ws://127.0.0.1:9333/devtools/browser/e"]
            })
            .to_string(),
        )
        .unwrap();
        let status = f.runtime.disconnect_browser(&f.events).await.unwrap();
        assert!(!f.route().exists());
        assert_eq!(status.default_browser, "clean");
        assert_eq!(
            read_slipwing_pref(f.runtime.data_dir(), "browser").as_deref(),
            Some("clean")
        );
    }

    #[tokio::test]
    async fn probe_browser_connection_reports_edge_fields_additively() {
        let f = Fixture::new("probe-edge-fields");
        let route = web_route_file(f.runtime.data_dir());
        fs::write(
            &route,
            json!({
                "session": SLIPWING_WEB_SESSION,
                "browser": "edge",
                "flags": ["--cdp", "ws://127.0.0.1:9333/devtools/browser/e"]
            })
            .to_string(),
        )
        .unwrap();
        let status = f.runtime.get_status().await;
        // Linux/test hosts probe nothing; the route identity must still be reported.
        assert_eq!(
            status.browser_connection.connected_browser.as_deref(),
            Some("edge")
        );
        assert_eq!(status.browser_connection.status, "stale");
        let _ = fs::remove_file(&route);
    }

    #[tokio::test]
    async fn security_connect_browser_rejects_non_loopback_or_flag_cdp_url() {
        let f = Fixture::new("connect-cdp-security");
        for bad in ["--remote-host=evil", "http://10.0.0.1:9222", "http://evil.com:9222"] {
            let err = f
                .runtime
                .connect_with_budget(Some(bad), None, false, &f.events, Duration::from_secs(2))
                .await
                .expect_err("unsafe CDP URL must be rejected before invoking workflow");
            assert!(
                err.contains("Slipwing CDP URL"),
                "unexpected error for {bad}: {err}"
            );
        }
    }

    #[tokio::test]
    async fn probe_browser_connection_reports_wisp_route_as_wisp_not_chrome() {
        let f = Fixture::new("probe-wisp-kind");
        let route = web_route_file(f.runtime.data_dir());
        fs::write(
            &route,
            r#"{"session":"agent-desktop-web","engine":"wisp","bidi":"ws://127.0.0.1:9333/session"}"#,
        )
        .unwrap();
        let status = f.runtime.get_status().await;
        assert_eq!(status.browser_connection.connected_browser.as_deref(), Some("wisp"));
        assert_eq!(status.browser_connection.bidi_url.as_deref(), Some("ws://127.0.0.1:9333/session"));
        assert_eq!(status.browser_connection.cdp_url, None);
        // Unprobed unreachable Wisp routes stay `stale` rather than being
        // reported as a dead Chrome session; the wisp identity distinguishes them.
        assert_eq!(status.browser_connection.status, "stale");
        assert!(!status.browser_connection.connected);
        let _ = fs::remove_file(&route);
    }

    #[tokio::test]
    async fn probe_browser_connection_reports_reachable_wisp_route_as_connected() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let f = Fixture::new("probe-wisp-live");
        let route = web_route_file(f.runtime.data_dir());
        let bidi = format!("ws://127.0.0.1:{port}/session");
        fs::write(
            &route,
            format!(r#"{{"session":"agent-desktop-web","engine":"wisp","bidi":"{bidi}"}}"#),
        )
        .unwrap();
        let status = f.runtime.get_status().await;
        assert_eq!(
            status.browser_connection.connected_browser.as_deref(),
            Some("wisp")
        );
        assert_eq!(status.browser_connection.bidi_url.as_deref(), Some(bidi.as_str()));
        assert_eq!(status.browser_connection.status, "connected");
        assert!(status.browser_connection.connected);
        drop(listener);
        let after_stop = f.runtime.get_status().await;
        assert_eq!(after_stop.browser_connection.status, "stale");
        assert!(!after_stop.browser_connection.connected);
        let _ = fs::remove_file(&route);
    }

    #[test]
    fn resolve_probe_idle_timeout_ms_defaults_safely_and_honors_env() {
        assert_eq!(resolve_probe_idle_timeout_ms(true), "0");
        assert_eq!(resolve_probe_idle_timeout_ms(false), "180000");
        assert!(parse_loopback_socket_addrs("ws://10.0.0.1:9333/session").is_none());
        assert!(parse_loopback_socket_addrs("ws://127.0.0.1/session").is_none());
        assert_eq!(
            parse_loopback_socket_addrs("ws://127.0.0.1:9333/session")
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            parse_loopback_socket_addrs("ws://localhost:9333/session")
                .unwrap()
                .len(),
            2
        );
    }

    #[tokio::test]
    async fn connect_with_explicit_chrome_ignores_saved_default_and_stays_legacy() {
        let f = Fixture::new("connect-explicit-chrome");
        let status = f
            .runtime
            .connect_browser(None, Some("chrome"), false, &f.events)
            .await
            .unwrap();
        assert!(status.browser_connection.connected);
        assert_eq!(status.browser_connection.connected_browser.as_deref(), Some("chrome"));
        let route: Value = serde_json::from_str(&fs::read_to_string(f.route()).unwrap()).unwrap();
        assert!(route.get("browser").is_none(), "chrome keeps the legacy route shape: {route}");
        assert_eq!(route["flags"], json!(["--auto-connect"]));
    }

    #[tokio::test]
    async fn probe_browser_connection_confirms_just_connected_wisp_bidi_route() {
        let f = Fixture::new("connect-wisp-bidi-receipt");
        let route = web_route_file(f.runtime.data_dir());
        std::fs::write(
            &route,
            r#"{"session":"agent-desktop-web","engine":"wisp","bidi":"ws://127.0.0.1:57876/session"}"#,
        )
        .expect("write wisp route");
        let receipt = ConnectedRoute {
            cdp_url: Some("ws://127.0.0.1:57876/session"),
            tabs: 1,
        };
        let status = f
            .runtime
            .probe_browser_connection(None, Some(&receipt))
            .await;
        assert!(status.connected, "wisp bidi receipt must confirm connection");
        assert_eq!(status.status, "connected");
        assert_eq!(status.tabs, Some(1));
        assert_eq!(
            status.bidi_url.as_deref(),
            Some("ws://127.0.0.1:57876/session")
        );
    }

    #[test]
    fn resolves_bundled_node_across_env_electron_and_tauri_layouts() {
        let root = fresh_temp_dir("bundled-node-layouts");
        let binary_name = if cfg!(target_os = "windows") {
            "node.exe"
        } else {
            "node"
        };

        let explicit_dir = root.join("explicit");
        fs::create_dir_all(&explicit_dir).unwrap();
        let explicit_node = explicit_dir.join(binary_name);
        fs::write(&explicit_node, b"stub").unwrap();

        let electron_bin = root.join("electron").join("resources").join("bin");
        let electron_node_dir = root.join("electron").join("resources").join("node");
        fs::create_dir_all(&electron_bin).unwrap();
        fs::create_dir_all(&electron_node_dir).unwrap();
        let fake_daemon = electron_bin.join("flint-daemon");
        let electron_node = electron_node_dir.join(binary_name);
        fs::write(&fake_daemon, b"stub").unwrap();
        fs::write(&electron_node, b"stub").unwrap();

        let resolved_with_override =
            resolve_bundled_node_candidates_from(Some(&fake_daemon), None, Some(&explicit_node));
        assert_eq!(resolved_with_override, vec![explicit_node, electron_node.clone()]);

        let resolved_electron =
            resolve_bundled_node_candidates_from(Some(&fake_daemon), None, None);
        assert_eq!(resolved_electron, vec![electron_node]);

        let tauri_dir = root.join("tauri");
        let tauri_node_dir = tauri_dir.join("resources").join("node");
        fs::create_dir_all(&tauri_node_dir).unwrap();
        let tauri_exe = tauri_dir.join("flint-desktop");
        let tauri_node = tauri_node_dir.join(binary_name);
        fs::write(&tauri_exe, b"stub").unwrap();
        fs::write(&tauri_node, b"stub").unwrap();

        let resolved_tauri = resolve_bundled_node_candidates_from(Some(&tauri_exe), None, None);
        assert_eq!(resolved_tauri, vec![tauri_node]);

        // 安装目录父级存在同名 node 时，同级布局不得探测父级目录
        let outer_node_dir = root.join("node");
        fs::create_dir_all(&outer_node_dir).unwrap();
        let outer_node = outer_node_dir.join(binary_name);
        fs::write(&outer_node, b"outer").unwrap();
        let isolated_app = root.join("IsolatedFlint");
        fs::create_dir_all(&isolated_app).unwrap();
        let isolated_exe = isolated_app.join("flint-desktop");
        fs::write(&isolated_exe, b"stub").unwrap();
        assert!(resolve_bundled_node_candidates_from(Some(&isolated_exe), None, None).is_empty());

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn select_node_runtime_prefers_bundled_and_falls_back_on_missing_or_old() {
        let bundled = PathBuf::from("/app/resources/node/node");
        let system = PathBuf::from("/usr/bin/node");

        let hit_bundled = select_node_runtime_from_candidates(
            vec![
                (bundled.clone(), NodeRuntimeSource::Bundled),
                (system.clone(), NodeRuntimeSource::System),
            ],
            |p| {
                if p == bundled.as_path() {
                    Some("v22.24.0".into())
                } else {
                    Some("v24.0.0".into())
                }
            },
        )
        .unwrap();
        assert_eq!(hit_bundled.command, bundled);
        assert_eq!(hit_bundled.source, NodeRuntimeSource::Bundled);

        let fallback_old_bundled = select_node_runtime_from_candidates(
            vec![
                (bundled.clone(), NodeRuntimeSource::Bundled),
                (system.clone(), NodeRuntimeSource::System),
            ],
            |p| {
                if p == bundled.as_path() {
                    Some("v20.11.0".into())
                } else {
                    Some("v22.14.0".into())
                }
            },
        )
        .unwrap();
        assert_eq!(fallback_old_bundled.command, system);
        assert_eq!(fallback_old_bundled.source, NodeRuntimeSource::System);

        let best_old = select_node_runtime_from_candidates(
            vec![
                (bundled.clone(), NodeRuntimeSource::Bundled),
                (system.clone(), NodeRuntimeSource::System),
            ],
            |p| {
                if p == bundled.as_path() {
                    Some("v18.19.0".into())
                } else {
                    Some("v20.18.0".into())
                }
            },
        )
        .unwrap();
        assert_eq!(best_old.command, system);
        assert_eq!(best_old.major, 20);
        assert_eq!(best_old.source, NodeRuntimeSource::System);
    }

    #[test]
    fn share_with_acp_and_status_payload_carry_bundled_node_path_and_source() {
        let bundled = PathBuf::from(r"C:\Program Files\Flint\resources\node\node.exe");
        let workflow = PathBuf::from(r"C:\Program Files\Flint\resources\resources\slipwing\bin\workflow.js");
        let data_dir = PathBuf::from(r"C:\Users\demo\AppData\Roaming\flint\slipwing");
        let server = build_slipwing_acp_server(
            &bundled,
            &workflow,
            &data_dir,
            &[("FLINT_WISP_ENGINE".to_string(), "camoufox".to_string())],
        );
        assert_eq!(server.name, SLIPWING_MCP_SERVER_NAME);
        assert_eq!(server.command, bundled);
        assert_eq!(server.args, vec![workflow.to_string_lossy().to_string(), "mcp".to_string()]);
        assert!(server.env.contains(&("AGENT_DESKTOP_HOME".to_string(), data_dir.to_string_lossy().to_string())));

        let payload = SlipwingStatusPayload {
            supported: true,
            engine: "slipwing".into(),
            bundled: true,
            bundle_version: Some("0.4.0".into()),
            node_available: true,
            node_supported: true,
            node_version: Some("v22.24.0".into()),
            node_source: Some("bundled".into()),
            running: true,
            status: "running".into(),
            tool_count: 10,
            default_mode: "background".into(),
            default_browser: "clean".into(),
            share_with_acp: true,
            data_dir: data_dir.to_string_lossy().into_owned(),
            error: None,
            browser_connection: SlipwingBrowserConnectionStatus::default(),
            preference_outcome: None,
        };
        let wire = serde_json::to_value(&payload).unwrap();
        assert_eq!(wire["nodeSource"], "bundled");

        // 旧版载荷缺失 nodeSource 时应可平滑反序列化为 None
        let mut legacy = wire;
        legacy.as_object_mut().unwrap().remove("nodeSource");
        let decoded: SlipwingStatusPayload = serde_json::from_value(legacy).unwrap();
        assert_eq!(decoded.node_source, None);
    }

    #[test]
    fn connect_cli_args_reject_explicit_browser_with_wisp_bidi_and_preserve_implicit() {
        assert!(build_connect_cli_args(
            Some("chrome"),
            "chrome",
            Some("ws://127.0.0.1:9333/session"),
        )
        .unwrap_err()
        .contains("Wisp BiDi"));
        assert!(build_connect_cli_args(
            Some("edge"),
            "edge",
            Some("ws://127.0.0.1:9333/session"),
        )
        .unwrap_err()
        .contains("Wisp BiDi"));
        assert_eq!(
            build_connect_cli_args(Some("chrome"), "chrome", Some("http://127.0.0.1:9222")).unwrap(),
            vec!["connect", "--cdp", "http://127.0.0.1:9222", "--browser", "chrome"]
        );
        assert_eq!(
            build_connect_cli_args(
                Some("edge"),
                "edge",
                Some("ws://127.0.0.1:9333/devtools/browser/e1"),
            )
            .unwrap(),
            vec!["connect", "--cdp", "ws://127.0.0.1:9333/devtools/browser/e1", "--browser", "edge"]
        );
        assert_eq!(
            build_connect_cli_args(None, "chrome", Some("ws://127.0.0.1:9333/session")).unwrap(),
            vec!["connect", "--cdp", "ws://127.0.0.1:9333/session"]
        );
        assert_eq!(
            build_connect_cli_args(None, "chrome", None).unwrap(),
            vec!["connect", "--browser", "chrome"]
        );
    }

    #[tokio::test]
    async fn connect_rejects_explicit_chrome_or_edge_with_wisp_bidi_endpoint_before_spawning() {
        let f = Fixture::new("connect-explicit-wisp-reject");
        for browser in ["chrome", "edge"] {
            let err = f
                .runtime
                .connect_with_budget(
                    Some("ws://127.0.0.1:59999/session"),
                    Some(browser),
                    true,
                    &f.events,
                    Duration::from_secs(2),
                )
                .await
                .expect_err("explicit browser with Wisp /session must be rejected");
            assert!(
                err.contains("Wisp BiDi"),
                "expected Wisp BiDi rejection for {browser}: {err}"
            );
        }
        assert!(!f.route().exists());
        assert_eq!(read_slipwing_pref(f.runtime.data_dir(), "browser"), None);
    }
}
