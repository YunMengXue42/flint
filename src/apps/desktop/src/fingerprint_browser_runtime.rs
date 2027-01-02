//! Managed desktop runtime for `adryfish/fingerprint-chromium`.
//!
//! Handles:
//! - On-demand download & extraction of platform-matching GitHub Release assets
//!   (with optional mirror prefix and local binary import),
//! - Profile lifecycle (headed login window + loopback CDP automation instances),
//! - Slipwing / ACP environment variable resolution so bundled `agent-browser`
//!   and Slipwing `clean` / `space` runs transparently use the fingerprint kernel.

use std::collections::HashMap;
use std::io::Write;
use std::net::TcpListener;
use std::path::{Component, Path, PathBuf};
use std::process::{Child, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use log::{info, warn};
use openbitfun_core::infrastructure::try_get_path_manager_arc;
use openbitfun_core::service::config::types::AIConfig;
use openbitfun_core::service::config::ConfigService;
use openbitfun_core::service::fingerprint_browser::{
    bidi_url_for_port, build_camoufox_launch_plan, build_chromium_launch_args,
    build_slipwing_browser_env_for_engine_with_idle, load_active_manifest_for_engine,
    remove_active_manifest_for_engine, resolve_effective_executable_with_bundled,
    resolve_engine_runtime_root, resolve_profiles_root, resolve_runtime_root,
    save_active_manifest_for_engine, should_recycle_idle_instance, BrowserEngineKind,
    FingerprintBrowserDownloadProgress, FingerprintBrowserStatus, FingerprintProfile,
    FingerprintProfileStore, FingerprintProfileUpsert, KernelManifest, KernelSource, LaunchMode,
    RunningBrowserInstance, BROWSER_PROTOCOL_BIDI, BROWSER_PROTOCOL_CDP,
    DEFAULT_FINGERPRINT_PROFILE_ID,
};
use openbitfun_core::util::process_manager;
use serde::{Deserialize, Serialize};
use tauri::{AppHandle, Manager};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PreviewTargetInfo {
    pub profile_id: String,
    pub cdp_port: u16,
    pub cdp_url: String,
    pub target_id: String,
    pub page_ws_url: String,
    pub url: String,
    pub title: String,
}

pub const FINGERPRINT_BROWSER_PROGRESS_EVENT: &str = "fingerprint-browser:download-progress";
const GITHUB_RELEASES_API: &str =
    "https://api.github.com/repos/adryfish/fingerprint-chromium/releases?per_page=10";
// `daijro/camoufox` was renamed to `daijro/camoucat` (GitHub redirects the
// old API path, but asset names changed to `camoucat-<ver>-...` too).
const CAMOUFOX_GITHUB_RELEASES_API: &str =
    "https://api.github.com/repos/daijro/camoucat/releases?per_page=10";
const CAMOUFOX_REPO_LABEL: &str = "daijro/camoucat";

// Establish ownership before the first endpoint await. Cancellation, poisoned
// locks, replacement and timeout all drop the tree, including renderer children.
struct OwnedBrowser {
    root: Child,
    #[cfg(windows)]
    tree: Option<flint_kernel::browser_guard::BrowserTree>,
}

impl OwnedBrowser {
    fn spawn(cmd: &mut std::process::Command) -> std::io::Result<Self> {
        #[cfg(windows)]
        {
            let (root, tree) = flint_kernel::browser_guard::spawn_owned(cmd)?;
            Ok(Self {
                root,
                tree: Some(tree),
            })
        }
        #[cfg(not(windows))]
        {
            Ok(Self { root: cmd.spawn()? })
        }
    }

    fn running(&mut self, port: Option<u16>) -> bool {
        let Ok(Some(status)) = self.root.try_wait() else {
            return true;
        };
        #[cfg(windows)]
        {
            status.success()
                && self.tree.as_ref().is_some_and(|job| {
                    job.query_process_id_list()
                        .is_ok_and(|pids| !pids.is_empty())
                })
                && port.is_none_or(|port| {
                    std::net::TcpStream::connect_timeout(
                        &std::net::SocketAddr::from(([127, 0, 0, 1], port)),
                        Duration::from_millis(100),
                    )
                    .is_ok()
                })
        }
        #[cfg(not(windows))]
        {
            let _ = (status, port);
            false
        }
    }
}

impl Drop for OwnedBrowser {
    fn drop(&mut self) {
        #[cfg(windows)]
        drop(self.tree.take());
        let _ = self.root.kill();
        let _ = self.root.wait();
    }
}

struct ManagedChild {
    child: OwnedBrowser,
    info: RunningBrowserInstance,
    /// Idle clock: recycled when older than the configured `idle_timeout_secs`.
    last_used_at: Instant,
}

pub struct FingerprintBrowserRuntime {
    instances: Mutex<HashMap<String, ManagedChild>>,
    launching: Mutex<HashMap<String, tokio_util::sync::CancellationToken>>,
    installing: AtomicBool,
}

// Keep the port reserved in the map's critical section until the old tree is
// gone; never clear a replacement's route before the old process is stopped.
fn retire_browser<T>(owned: T, wisp_port: Option<u16>, clear: impl FnOnce(u16)) {
    drop(owned);
    if let Some(port) = wisp_port {
        clear(port);
    }
}

#[cfg(test)]
#[test]
fn browser_guard_reaps_before_clearing_the_wisp_route() {
    use std::cell::Cell;
    struct Fixture<'a>(&'a Cell<bool>);
    impl Drop for Fixture<'_> {
        fn drop(&mut self) {
            self.0.set(true);
        }
    }
    let stopped = Cell::new(false);
    let cleared = Cell::new(None);
    retire_browser(Fixture(&stopped), Some(9333), |port| {
        assert!(stopped.get());
        cleared.set(Some(port));
    });
    assert_eq!(cleared.get(), Some(9333));
    stopped.set(false);
    retire_browser(Fixture(&stopped), None, |_| {
        panic!("non-Wisp route must survive")
    });
    assert!(stopped.get());
}

impl FingerprintBrowserRuntime {
    pub fn new() -> Self {
        Self {
            instances: Mutex::new(HashMap::new()),
            launching: Mutex::new(HashMap::new()),
            installing: AtomicBool::new(false),
        }
    }

    pub fn is_installing(&self) -> bool {
        self.installing.load(Ordering::SeqCst)
    }

    fn running_bidi_port(&self, profile_id: &str) -> Option<u16> {
        let map = self.instances.lock().ok()?;
        match map.get(profile_id) {
            Some(managed) if managed.info.effective_engine() == BrowserEngineKind::Camoufox => {
                managed.info.cdp_port
            }
            _ => None,
        }
    }

    async fn prune(
        self: &Arc<Self>,
        idle_secs: u64,
    ) -> Result<Vec<RunningBrowserInstance>, String> {
        let runtime = Arc::clone(self);
        tokio::task::spawn_blocking(move || runtime.prune_and_list_running_with_timeout(idle_secs))
            .await
            .map_err(|e| format!("Browser cleanup worker failed: {e}"))
    }

    /// Prunes exited instances and recycles instances idle beyond
    /// `idle_timeout_secs` (0 disables). Profile data dirs stay on disk.
    fn prune_and_list_running_with_timeout(
        &self,
        idle_timeout_secs: u64,
    ) -> Vec<RunningBrowserInstance> {
        let now = Instant::now();
        let Ok(mut map) = self.instances.lock() else {
            return Vec::new();
        };
        // Extract ownership instead of clearing the route from retain() while
        // the old process still owns the profile and its loopback endpoint.
        let expired = map.extract_if(|_, managed| {
            let port = managed.info.cdp_port;
            let alive = managed.child.running(port);
            let wisp_port =
                port.filter(|_| managed.info.effective_engine() == BrowserEngineKind::Camoufox);
            let idle = should_recycle_idle_instance(managed.last_used_at, idle_timeout_secs, now)
                && !flint_kernel::browser_guard::recent_bidi(
                    &crate::slipwing_runtime::resolve_slipwing_data_dir(),
                    wisp_port,
                    idle_timeout_secs,
                );
            !alive || idle
        });
        for (_, managed) in expired {
            let wisp_port = managed
                .info
                .cdp_port
                .filter(|_| managed.info.effective_engine() == BrowserEngineKind::Camoufox);
            retire_browser(managed.child, wisp_port, Self::clear_wisp_route_for_port);
        }
        let mut list: Vec<_> = map.values().map(|m| m.info.clone()).collect();
        list.sort_by(|a, b| a.profile_id.cmp(&b.profile_id));
        list
    }

    fn touch_profile(&self, profile_id: &str) {
        if let Ok(mut map) = self.instances.lock() {
            if let Some(managed) = map.get_mut(profile_id) {
                managed.last_used_at = Instant::now();
            }
        }
    }

    /// Removes the saved Slipwing route only when it is the Wisp route for
    /// the stopped Camoufox instance, so a Chrome/Edge route is untouched.
    fn clear_wisp_route_for_port(port: u16) {
        let home = crate::slipwing_runtime::resolve_slipwing_data_dir();
        let _ = std::fs::remove_file(home.join(format!("wisp-live-{port}")));
        let route = crate::slipwing_runtime::web_route_file(&home);
        let Ok(raw) = std::fs::read_to_string(&route) else {
            return;
        };
        let Ok(json) = serde_json::from_str::<serde_json::Value>(&raw) else {
            return;
        };
        if json.get("engine").and_then(|v| v.as_str()) != Some("wisp") {
            return;
        }
        let Some(bidi) = json.get("bidi").and_then(|v| v.as_str()) else {
            return;
        };
        if reqwest::Url::parse(bidi).ok().and_then(|u| u.port()) == Some(port) {
            let _ = std::fs::remove_file(&route);
        }
    }

    pub fn stop_profile(&self, profile_id: &str) -> Result<bool, String> {
        let pending = self.launching.lock().unwrap_or_else(|e| e.into_inner());
        let cancelled = pending.get(profile_id).is_some_and(|t| {
            t.cancel();
            true
        });
        Ok(self.stop_ready(profile_id)? || cancelled)
    }

    fn stop_ready(&self, profile_id: &str) -> Result<bool, String> {
        let mut map = self
            .instances
            .lock()
            .map_err(|_| "Fingerprint browser runtime lock poisoned".to_string())?;
        let Some(managed) = map.remove(profile_id) else {
            return Ok(false);
        };
        let wisp_port = if managed.info.effective_engine() == BrowserEngineKind::Camoufox {
            managed.info.cdp_port
        } else {
            None
        };
        drop(managed.child);
        info!(
            "Stopped fingerprint browser profile '{}' (pid {})",
            profile_id, managed.info.pid
        );
        if let Some(port) = wisp_port {
            Self::clear_wisp_route_for_port(port);
        }
        Ok(true)
    }

    pub fn stop_all(&self) {
        let pending = self.launching.lock().unwrap_or_else(|e| e.into_inner());
        for token in pending.values() {
            token.cancel();
        }
        let Ok(mut map) = self.instances.lock() else {
            return;
        };
        for (profile_id, managed) in map.drain() {
            let wisp_port = if managed.info.effective_engine() == BrowserEngineKind::Camoufox {
                managed.info.cdp_port
            } else {
                None
            };
            drop(managed.child);
            info!(
                "Stopped fingerprint browser profile '{}' on shutdown (pid {})",
                profile_id, managed.info.pid
            );
            if let Some(port) = wisp_port {
                Self::clear_wisp_route_for_port(port);
            }
        }
    }
}

impl Default for FingerprintBrowserRuntime {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for FingerprintBrowserRuntime {
    fn drop(&mut self) {
        self.stop_all();
    }
}

static GLOBAL_RUNTIME: OnceLock<Arc<FingerprintBrowserRuntime>> = OnceLock::new();

pub fn global_fingerprint_browser_runtime() -> Arc<FingerprintBrowserRuntime> {
    GLOBAL_RUNTIME
        .get_or_init(|| Arc::new(FingerprintBrowserRuntime::new()))
        .clone()
}

pub fn resolve_user_data_dir() -> PathBuf {
    if let Ok(pm) = try_get_path_manager_arc() {
        return pm.user_data_dir().to_path_buf();
    }
    dirs::config_dir()
        .unwrap_or_else(std::env::temp_dir)
        .join("flint")
}

pub fn profile_store() -> FingerprintProfileStore {
    FingerprintProfileStore::new(resolve_user_data_dir())
}

/// Resolves a pre-bundled `fingerprint-chromium` kernel shipped alongside the
/// desktop executable (`resources/fingerprint-chromium/` or `fingerprint-chromium/`).
pub fn resolve_bundled_executable() -> Option<(PathBuf, Option<String>)> {
    let mut candidates = Vec::new();
    if let Ok(exe) = std::env::current_exe() {
        if let Some(exe_dir) = exe.parent() {
            candidates.push(exe_dir.join("resources").join("fingerprint-chromium"));
            candidates.push(exe_dir.join("fingerprint-chromium"));
        }
    }
    candidates.push(
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("resources")
            .join("fingerprint-chromium"),
    );

    for root in candidates {
        if let Some(exe) = find_chromium_executable(&root) {
            let version = std::fs::read_to_string(root.join("version.txt"))
                .ok()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty());
            return Some((exe, version));
        }
    }
    None
}

fn resolve_effective_kernel(
    user_data_dir: &Path,
    custom_executable_path: Option<&str>,
) -> Option<(PathBuf, KernelSource, Option<String>)> {
    resolve_effective_kernel_for_engine(
        user_data_dir,
        BrowserEngineKind::Chromium,
        custom_executable_path,
    )
    .map(|(exe, src, ver, _)| (exe, src, ver))
}

/// Engine-aware desktop kernel resolution (mirrors the daemon runtime):
/// custom import → per-engine managed install → chromium fallback for
/// camoufox configs → legacy `state.json` import.
fn resolve_effective_kernel_for_engine(
    user_data_dir: &Path,
    engine: BrowserEngineKind,
    custom_executable_path: Option<&str>,
) -> Option<(PathBuf, KernelSource, Option<String>, BrowserEngineKind)> {
    if let Some(custom) = custom_executable_path
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let path = PathBuf::from(custom);
        if path.is_file() {
            // An import is only valid for its own engine: never launch a
            // Chromium binary as the Camoufox kernel (or vice versa).
            match detect_engine_from_path(&path) {
                Some(detected) if detected != engine => {
                    warn!(
                        "Ignoring fingerprint browser custom executable '{}' detected as {detected} while {engine} is configured",
                        path.display()
                    );
                }
                _ => {
                    return Some((
                        path,
                        KernelSource::LocalImport,
                        Some("local".to_string()),
                        engine,
                    ));
                }
            }
        }
    }
    if let Some(manifest) = load_active_manifest_for_engine(user_data_dir, engine) {
        return Some((
            PathBuf::from(&manifest.executable_path),
            manifest.source,
            Some(manifest.version),
            engine,
        ));
    }
    if engine == BrowserEngineKind::Camoufox {
        if let Some((exe, src, ver)) = resolve_effective_executable_with_bundled(
            user_data_dir,
            None,
            resolve_bundled_executable(),
        ) {
            return Some((exe, src, ver, BrowserEngineKind::Chromium));
        }
    }
    None
}

/// Computes Slipwing / `agent-browser` environment variables when the fingerprint
/// browser kernel is enabled, installed, and opted in for Slipwing.
pub fn resolve_slipwing_env_for_config(ai: &AIConfig) -> Vec<(String, String)> {
    let cfg = &ai.fingerprint_browser;
    if !cfg.enabled || !cfg.use_with_slipwing {
        return Vec::new();
    }
    let user_data_dir = resolve_user_data_dir();
    let Some((executable, _, _, effective_engine)) = resolve_effective_kernel_for_engine(
        &user_data_dir,
        cfg.engine,
        cfg.custom_executable_path.as_deref(),
    ) else {
        return Vec::new();
    };
    let store = FingerprintProfileStore::new(user_data_dir);
    let Ok(profile) = store.resolve_default_profile(&cfg.default_profile_id) else {
        return Vec::new();
    };
    // Refresh the idle clock on active Slipwing/Wisp env resolution so
    // long-running automation tasks are never reaped mid-session.
    let runtime = global_fingerprint_browser_runtime();
    runtime.touch_profile(&profile.id);
    // A running camoufox instance of the same profile exposes its live
    // WebDriver BiDi port so the Wisp driver can attach to it directly.
    let bidi_port = runtime.running_bidi_port(&profile.id);
    build_slipwing_browser_env_for_engine_with_idle(
        effective_engine,
        &executable,
        &profile,
        bidi_port,
        cfg.idle_timeout_secs,
    )
}

/// Non-blocking startup bootstrap: if the fingerprint browser is enabled with
/// `auto_install_on_startup` and no kernel (bundled, downloaded, or imported)
/// is present yet, silently downloads `adryfish/fingerprint-chromium` in the
/// background and re-syncs Slipwing / ACP once ready.
pub fn spawn_startup_bootstrap(app_handle: AppHandle) {
    let config = Arc::downgrade(&app_handle.state::<crate::api::AppState>().config_service);
    tokio::spawn(async move {
        let runtime = global_fingerprint_browser_runtime();
        loop {
            tokio::time::sleep(Duration::from_secs(15)).await;
            let Some(config) = config.upgrade() else {
                break;
            };
            if runtime.instances.try_lock().is_ok_and(|m| m.is_empty()) {
                continue;
            }
            if let Ok(ai) = config.get_config::<AIConfig>(Some("ai")).await {
                if let Err(error) = runtime
                    .prune(ai.fingerprint_browser.idle_timeout_secs)
                    .await
                {
                    warn!("{error}");
                }
            }
        }
    });
    tokio::spawn(async move {
        let state = app_handle.state::<crate::api::AppState>();
        let Ok(ai) = state
            .config_service
            .get_config::<AIConfig>(Some("ai"))
            .await
        else {
            return;
        };
        let cfg = &ai.fingerprint_browser;
        if !cfg.enabled || !cfg.auto_install_on_startup {
            return;
        }
        let user_data_dir = resolve_user_data_dir();
        if resolve_effective_kernel(&user_data_dir, cfg.custom_executable_path.as_deref()).is_some()
        {
            return;
        }
        info!("Fingerprint browser kernel missing on startup; starting background auto-install");
        match install_latest_kernel(&state.config_service, Some(app_handle.clone()), None).await {
            Ok(manifest) => {
                info!(
                    "Startup auto-install of fingerprint-chromium {} completed; resyncing Slipwing",
                    manifest.version
                );
                if let Err(err) = crate::slipwing_runtime::sync_slipwing_runtime(
                    &state.config_service,
                    state.mcp_service.as_ref(),
                    state.acp_client_service.as_ref(),
                    true,
                )
                .await
                {
                    warn!(
                        "Failed to resync Slipwing after startup fingerprint browser install: {}",
                        err
                    );
                }
            }
            Err(err) => {
                warn!(
                    "Background startup install of fingerprint-chromium skipped/failed (can retry in Settings): {}",
                    err
                );
            }
        }
    });
}

pub async fn get_status(
    config_service: &Arc<ConfigService>,
) -> Result<FingerprintBrowserStatus, String> {
    let ai: AIConfig = config_service
        .get_config(Some("ai"))
        .await
        .map_err(|e| e.to_string())?;
    let cfg = ai.fingerprint_browser;
    let user_data_dir = resolve_user_data_dir();
    let runtime_dir = resolve_runtime_root(&user_data_dir);
    let profiles_dir = resolve_profiles_root(&user_data_dir);
    let store = FingerprintProfileStore::new(user_data_dir.clone());
    let profiles = store.ensure_default_and_list()?;

    let effective = resolve_effective_kernel_for_engine(
        &user_data_dir,
        cfg.engine,
        cfg.custom_executable_path.as_deref(),
    );
    let installed = effective.is_some();
    let (executable_path, kernel_source, kernel_version, status_engine) = match effective {
        Some((exe, src, ver, engine)) => (
            Some(exe.to_string_lossy().to_string()),
            Some(src),
            ver,
            engine,
        ),
        None => (None, None, None, cfg.engine),
    };

    let slipwing_injected = installed && cfg.enabled && cfg.use_with_slipwing;
    let runtime = global_fingerprint_browser_runtime();
    let running_instances = runtime.prune(cfg.idle_timeout_secs).await?;

    let default_profile_id = if profiles.iter().any(|p| p.id == cfg.default_profile_id) {
        cfg.default_profile_id
    } else {
        DEFAULT_FINGERPRINT_PROFILE_ID.to_string()
    };

    Ok(FingerprintBrowserStatus {
        enabled: cfg.enabled,
        use_with_slipwing: cfg.use_with_slipwing,
        installed,
        kernel_source,
        kernel_version,
        executable_path,
        custom_executable_path: cfg.custom_executable_path,
        download_mirror_prefix: cfg.download_mirror_prefix,
        runtime_dir: runtime_dir.to_string_lossy().to_string(),
        profiles_dir: profiles_dir.to_string_lossy().to_string(),
        default_profile_id,
        slipwing_injected,
        installing: runtime.is_installing(),
        profiles,
        running_instances,
        engine: Some(status_engine),
        configured_engine: Some(cfg.engine),
        idle_timeout_secs: Some(cfg.idle_timeout_secs),
        error: None,
    })
}

pub async fn upsert_profile(input: FingerprintProfileUpsert) -> Result<FingerprintProfile, String> {
    tokio::task::spawn_blocking(move || profile_store().upsert_profile(input))
        .await
        .map_err(|e| e.to_string())?
}

pub async fn delete_profile(
    config_service: &Arc<ConfigService>,
    profile_id: &str,
    remove_data_dir: bool,
) -> Result<(), String> {
    let runtime = global_fingerprint_browser_runtime();
    let _ = runtime.stop_profile(profile_id);

    let id_owned = profile_id.to_string();
    tokio::task::spawn_blocking(move || profile_store().delete_profile(&id_owned, remove_data_dir))
        .await
        .map_err(|e| e.to_string())??;

    // Reset default profile if the deleted profile happened to be selected.
    let mut ai: AIConfig = config_service
        .get_config(Some("ai"))
        .await
        .map_err(|e| e.to_string())?;
    if ai.fingerprint_browser.default_profile_id == profile_id {
        ai.fingerprint_browser.default_profile_id = DEFAULT_FINGERPRINT_PROFILE_ID.to_string();
        config_service
            .set_config("ai.fingerprint_browser", ai.fingerprint_browser)
            .await
            .map_err(|e| e.to_string())?;
    }
    Ok(())
}

pub async fn set_default_profile(
    config_service: &Arc<ConfigService>,
    profile_id: &str,
) -> Result<(), String> {
    let exists = profile_store().get_profile(profile_id)?.is_some();
    if !exists {
        return Err(format!("Fingerprint profile not found: {profile_id}"));
    }
    let mut ai: AIConfig = config_service
        .get_config(Some("ai"))
        .await
        .map_err(|e| e.to_string())?;
    ai.fingerprint_browser.default_profile_id = profile_id.to_string();
    config_service
        .set_config("ai.fingerprint_browser", ai.fingerprint_browser)
        .await
        .map_err(|e| e.to_string())
}

pub async fn update_settings(
    config_service: &Arc<ConfigService>,
    enabled: Option<bool>,
    use_with_slipwing: Option<bool>,
    download_mirror_prefix: Option<Option<String>>,
    engine: Option<BrowserEngineKind>,
    idle_timeout_secs: Option<u64>,
) -> Result<(), String> {
    let mut ai: AIConfig = config_service
        .get_config(Some("ai"))
        .await
        .map_err(|e| e.to_string())?;
    if let Some(v) = enabled {
        ai.fingerprint_browser.enabled = v;
    }
    if let Some(v) = use_with_slipwing {
        ai.fingerprint_browser.use_with_slipwing = v;
    }
    if let Some(mirror_opt) = download_mirror_prefix {
        ai.fingerprint_browser.download_mirror_prefix = mirror_opt
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
    }
    if let Some(next_engine) = engine {
        if next_engine != ai.fingerprint_browser.engine {
            // A custom import is engine-specific: a Chromium binary cannot
            // serve as the Camoufox kernel and vice versa. Drop conflicting
            // imports so the switch takes effect instead of launching the
            // wrong engine.
            let conflicting = ai
                .fingerprint_browser
                .custom_executable_path
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .and_then(|custom| detect_engine_from_path(Path::new(custom)))
                .is_some_and(|detected| detected != next_engine);
            if conflicting {
                ai.fingerprint_browser.custom_executable_path = None;
            }
            ai.fingerprint_browser.engine = next_engine;
        }
    }
    if let Some(idle) = idle_timeout_secs {
        ai.fingerprint_browser.idle_timeout_secs = idle;
    }
    config_service
        .set_config("ai.fingerprint_browser", ai.fingerprint_browser)
        .await
        .map_err(|e| e.to_string())
}

/// Locates a Chromium executable inside a file or extracted directory.
fn find_chromium_executable(path: &Path) -> Option<PathBuf> {
    if path.is_file() {
        return Some(path.to_path_buf());
    }
    if !path.is_dir() {
        return None;
    }

    #[cfg(target_os = "windows")]
    let target_names: &[&str] = &["chrome.exe", "chromium.exe"];
    #[cfg(target_os = "macos")]
    let target_names: &[&str] = &["Chromium", "Google Chrome"];
    #[cfg(all(not(target_os = "windows"), not(target_os = "macos")))]
    let target_names: &[&str] = &["chrome", "chromium"];

    // BFS up to depth 4 so top-level folder wrappers in release archives are handled cleanly.
    let mut queue = std::collections::VecDeque::new();
    queue.push_back((path.to_path_buf(), 0usize));
    while let Some((dir, depth)) = queue.pop_front() {
        if depth > 4 {
            continue;
        }
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let entry_path = entry.path();
            if entry_path.is_file() {
                if let Some(name) = entry_path.file_name().and_then(|n| n.to_str()) {
                    if target_names
                        .iter()
                        .any(|target| name.eq_ignore_ascii_case(target))
                    {
                        return Some(entry_path);
                    }
                }
            } else if entry_path.is_dir() {
                queue.push_back((entry_path, depth + 1));
            }
        }
    }
    None
}

pub async fn import_local_executable(
    config_service: &Arc<ConfigService>,
    raw_path: &str,
    engine_override: Option<BrowserEngineKind>,
) -> Result<String, String> {
    let trimmed = raw_path.trim();
    if trimmed.is_empty() {
        return Err("Local executable path cannot be empty".to_string());
    }
    let path = Path::new(trimmed);

    let mut ai: AIConfig = config_service
        .get_config(Some("ai"))
        .await
        .map_err(|e| e.to_string())?;
    // Resolve the engine this import belongs to: explicit request wins,
    // otherwise the configured engine, otherwise auto-detect from the path
    // (mirrors the daemon runtime).
    let mut target_engine = engine_override.unwrap_or(ai.fingerprint_browser.engine);
    if let Some(detected) = detect_engine_from_path(path) {
        if let Some(explicit) = engine_override {
            if explicit != detected {
                return Err(format!(
                    "Import path points to a {detected} kernel but the request asked for {explicit}"
                ));
            }
        } else if detected != ai.fingerprint_browser.engine {
            target_engine = detected;
        }
    }

    let resolved = match target_engine {
        BrowserEngineKind::Camoufox => find_camoufox_executable(path),
        BrowserEngineKind::Chromium => find_chromium_executable(path),
    }
    .ok_or_else(|| match target_engine {
        BrowserEngineKind::Camoufox => format!(
            "Could not find Camoufox executable (`camoufox.exe` / `firefox.exe`) at: {trimmed}"
        ),
        BrowserEngineKind::Chromium => {
            format!("Could not find Chromium executable (`chrome.exe` / `chrome`) at: {trimmed}")
        }
    })?;
    let canonical = dunce::canonicalize(&resolved).unwrap_or(resolved);
    let canonical_str = canonical.to_string_lossy().to_string();

    ai.fingerprint_browser.custom_executable_path = Some(canonical_str.clone());
    ai.fingerprint_browser.engine = target_engine;
    ai.fingerprint_browser.enabled = true;
    config_service
        .set_config("ai.fingerprint_browser", ai.fingerprint_browser)
        .await
        .map_err(|e| e.to_string())?;

    info!(
        "Imported local fingerprint {target_engine} executable: {}",
        canonical_str
    );
    Ok(canonical_str)
}

pub async fn uninstall_kernel(
    config_service: &Arc<ConfigService>,
    clear_custom_path: bool,
) -> Result<(), String> {
    let runtime = global_fingerprint_browser_runtime();
    runtime.stop_all();

    let user_data_dir = resolve_user_data_dir();
    let engine = {
        let ai: AIConfig = config_service
            .get_config(Some("ai"))
            .await
            .map_err(|e| e.to_string())?;
        ai.fingerprint_browser.engine
    };
    if let Some(manifest) = load_active_manifest_for_engine(&user_data_dir, engine) {
        let install_dir = PathBuf::from(&manifest.install_dir);
        let runtime_root = resolve_engine_runtime_root(&user_data_dir, engine);
        if install_dir.starts_with(&runtime_root) && install_dir.exists() {
            let _ = std::fs::remove_dir_all(&install_dir);
        }
    }
    remove_active_manifest_for_engine(&user_data_dir, engine)?;

    let mut ai: AIConfig = config_service
        .get_config(Some("ai"))
        .await
        .map_err(|e| e.to_string())?;
    if clear_custom_path {
        ai.fingerprint_browser.custom_executable_path = None;
    }
    let still_has_exe = resolve_effective_kernel_for_engine(
        &user_data_dir,
        ai.fingerprint_browser.engine,
        ai.fingerprint_browser.custom_executable_path.as_deref(),
    )
    .is_some();
    if !still_has_exe {
        ai.fingerprint_browser.enabled = false;
        ai.fingerprint_browser.auto_install_on_startup = false;
    }
    config_service
        .set_config("ai.fingerprint_browser", ai.fingerprint_browser)
        .await
        .map_err(|e| e.to_string())?;

    info!("Uninstalled managed {engine} kernel");
    Ok(())
}

#[derive(Debug, Deserialize)]
struct GitHubRelease {
    tag_name: String,
    #[serde(default)]
    draft: bool,
    #[serde(default)]
    assets: Vec<GitHubAsset>,
}

#[derive(Debug, Deserialize)]
struct GitHubAsset {
    name: String,
    browser_download_url: String,
    #[serde(default)]
    size: u64,
}

fn asset_matches_host(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    #[cfg(target_os = "windows")]
    {
        lower.ends_with("_windows_x64.zip")
    }
    #[cfg(target_os = "linux")]
    {
        lower.ends_with("_linux.tar.xz")
    }
    #[cfg(target_os = "macos")]
    {
        lower.ends_with("_macos.dmg")
    }
}

/// Matches `daijro/camoucat` (formerly `daijro/camoufox`) release assets for
/// the current host (portable `.zip` only, `camoufox-`/`camoucat-` prefixed;
/// Windows requires `win` + `x86_64`/`win64`/`x64`, rejecting source bundles,
/// signature sidecars, installers, and non-x64 arches; Linux accepts the real
/// `lin.` marker plus legacy `linux`).
fn camoufox_asset_matches(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    if !(lower.starts_with("camoufox-") || lower.starts_with("camoucat-")) {
        return false;
    }
    if !lower.ends_with(".zip") {
        return false;
    }
    const COMMON_BANNED: [&str; 13] = [
        "source",
        "sig",
        "sha256",
        "sha512",
        "checksum",
        "sums",
        "sbom",
        "installer",
        "setup",
        "tar",
        ".json",
        ".txt",
        "dmg",
    ];
    if COMMON_BANNED.iter().any(|banned| lower.contains(banned)) {
        return false;
    }
    #[cfg(target_os = "windows")]
    {
        const WIN_BANNED: [&str; 9] = [
            "android", "arm64", "aarch64", "i686", "win32", "lin.", "linux", "mac.", "darwin",
        ];
        lower.contains("win")
            && (lower.contains("x86_64") || lower.contains("win64") || lower.contains("x64"))
            && !WIN_BANNED.iter().any(|banned| lower.contains(banned))
    }
    #[cfg(target_os = "linux")]
    {
        const LINUX_BANNED: [&str; 6] = ["android", "arm64", "aarch64", "i686", "win", "mac."];
        (lower.contains("lin.") || lower.contains("linux"))
            && lower.contains("x86_64")
            && !LINUX_BANNED.iter().any(|banned| lower.contains(banned))
    }
    #[cfg(target_os = "macos")]
    {
        const MAC_BANNED: [&str; 4] = ["android", "win", "lin.", "linux"];
        (lower.contains("mac.") || lower.contains("macos"))
            && !MAC_BANNED.iter().any(|banned| lower.contains(banned))
    }
    #[cfg(all(
        not(target_os = "windows"),
        not(target_os = "linux"),
        not(target_os = "macos")
    ))]
    {
        false
    }
}

/// Detects which engine an executable path points at by its file name
/// (mirrors the daemon runtime helper).
fn detect_engine_from_file_name(name: &str) -> Option<BrowserEngineKind> {
    let lower = name.to_ascii_lowercase();
    let stem = lower.strip_suffix(".exe").unwrap_or(&lower);
    const CAMOUFOX_STEMS: [&str; 3] = ["camoufox", "camoucat", "firefox"];
    const CHROMIUM_STEMS: [&str; 6] = [
        "chrome",
        "chromium",
        "chromium-browser",
        "google-chrome",
        "google chrome",
        "googlechrome",
    ];
    if CAMOUFOX_STEMS.contains(&stem) {
        Some(BrowserEngineKind::Camoufox)
    } else if CHROMIUM_STEMS.contains(&stem) {
        Some(BrowserEngineKind::Chromium)
    } else {
        None
    }
}

/// Detects the engine of a user-supplied file or directory path.
fn detect_engine_from_path(path: &Path) -> Option<BrowserEngineKind> {
    if path.is_file() {
        let name = path.file_name().and_then(|n| n.to_str())?;
        return detect_engine_from_file_name(name);
    }
    if !path.is_dir() {
        return None;
    }
    if find_camoufox_executable(path).is_some() {
        return Some(BrowserEngineKind::Camoufox);
    }
    if find_chromium_executable(path).is_some() {
        return Some(BrowserEngineKind::Chromium);
    }
    None
}

/// Locates a Camoufox / Firefox executable inside a file or extracted directory.
fn find_camoufox_executable(path: &Path) -> Option<PathBuf> {
    if path.is_file() {
        return Some(path.to_path_buf());
    }
    if !path.is_dir() {
        return None;
    }

    #[cfg(target_os = "windows")]
    let target_names: &[&str] = &["camoufox.exe", "camoucat.exe", "firefox.exe"];
    #[cfg(all(not(target_os = "windows")))]
    let target_names: &[&str] = &["camoufox", "camoucat", "firefox"];

    let mut queue = std::collections::VecDeque::new();
    queue.push_back((path.to_path_buf(), 0usize));
    while let Some((dir, depth)) = queue.pop_front() {
        if depth > 4 {
            continue;
        }
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let entry_path = entry.path();
            if entry_path.is_file() {
                if let Some(name) = entry_path.file_name().and_then(|n| n.to_str()) {
                    if target_names
                        .iter()
                        .any(|target| name.eq_ignore_ascii_case(target))
                    {
                        return Some(entry_path);
                    }
                }
            } else if entry_path.is_dir() {
                queue.push_back((entry_path, depth + 1));
            }
        }
    }
    None
}

fn apply_mirror_prefix(url: &str, mirror_prefix: Option<&str>) -> String {
    let Some(prefix) = mirror_prefix.map(str::trim).filter(|s| !s.is_empty()) else {
        return url.to_string();
    };
    if prefix.ends_with('/') {
        format!("{prefix}{url}")
    } else {
        format!("{prefix}/{url}")
    }
}

fn emit_progress(app: Option<&AppHandle>, progress: FingerprintBrowserDownloadProgress) {
    if let Some(handle) = app {
        let _ = crate::host_events::emit_host_event_or_tauri(
            handle,
            FINGERPRINT_BROWSER_PROGRESS_EVENT,
            &progress,
        );
    } else {
        let _ = crate::host_events::emit_host_event(FINGERPRINT_BROWSER_PROGRESS_EVENT, &progress);
    }
}

fn safe_join_extract(root: &Path, entry_path: &Path) -> Option<PathBuf> {
    let mut cleaned = PathBuf::new();
    for component in entry_path.components() {
        match component {
            Component::Normal(part) => cleaned.push(part),
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => return None,
        }
    }
    if cleaned.as_os_str().is_empty() {
        None
    } else {
        Some(root.join(cleaned))
    }
}

fn extract_archive(archive_path: &Path, dest_dir: &Path) -> Result<(), String> {
    std::fs::create_dir_all(dest_dir).map_err(|e| e.to_string())?;
    let name_lower = archive_path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or_default()
        .to_ascii_lowercase();

    if name_lower.ends_with(".zip") {
        let file = std::fs::File::open(archive_path).map_err(|e| e.to_string())?;
        let mut archive = zip::ZipArchive::new(file).map_err(|e| e.to_string())?;
        for idx in 0..archive.len() {
            let mut entry = archive.by_index(idx).map_err(|e| e.to_string())?;
            let Some(enclosed) = entry.enclosed_name() else {
                continue;
            };
            let Some(out_path) = safe_join_extract(dest_dir, &enclosed) else {
                continue;
            };
            if entry.is_dir() {
                std::fs::create_dir_all(&out_path).map_err(|e| e.to_string())?;
            } else {
                if let Some(parent) = out_path.parent() {
                    std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
                }
                let mut out_file = std::fs::File::create(&out_path).map_err(|e| e.to_string())?;
                std::io::copy(&mut entry, &mut out_file).map_err(|e| e.to_string())?;
            }
        }
        return Ok(());
    }

    if name_lower.ends_with(".tar.xz") {
        let file = std::fs::File::open(archive_path).map_err(|e| e.to_string())?;
        let decoder = xz2::read::XzDecoder::new(file);
        let mut archive = tar::Archive::new(decoder);
        for item in archive.entries().map_err(|e| e.to_string())? {
            let mut entry = item.map_err(|e| e.to_string())?;
            let rel_path = entry.path().map_err(|e| e.to_string())?.into_owned();
            let Some(out_path) = safe_join_extract(dest_dir, &rel_path) else {
                continue;
            };
            if let Some(parent) = out_path.parent() {
                std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
            }
            entry.unpack(&out_path).map_err(|e| e.to_string())?;
        }
        return Ok(());
    }

    Err(format!(
        "Unsupported archive format for automated extraction: {}. Please extract manually and use local import.",
        archive_path.display()
    ))
}

struct InstallGuard(Arc<FingerprintBrowserRuntime>);

impl Drop for InstallGuard {
    fn drop(&mut self) {
        self.0.installing.store(false, Ordering::SeqCst);
    }
}

pub async fn install_latest_kernel(
    config_service: &Arc<ConfigService>,
    app: Option<AppHandle>,
    mirror_override: Option<String>,
) -> Result<KernelManifest, String> {
    let runtime = global_fingerprint_browser_runtime();
    if runtime
        .installing
        .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
        .is_err()
    {
        return Err("Fingerprint Chromium installation is already in progress".to_string());
    }
    let _guard = InstallGuard(runtime.clone());

    let ai: AIConfig = config_service
        .get_config(Some("ai"))
        .await
        .map_err(|e| e.to_string())?;
    let engine = ai.fingerprint_browser.engine;
    let mirror = mirror_override
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or(ai.fingerprint_browser.download_mirror_prefix.as_deref());

    let (releases_api, repo_label) = match engine {
        BrowserEngineKind::Camoufox => (CAMOUFOX_GITHUB_RELEASES_API, CAMOUFOX_REPO_LABEL),
        BrowserEngineKind::Chromium => (GITHUB_RELEASES_API, "adryfish/fingerprint-chromium"),
    };

    emit_progress(
        app.as_ref(),
        FingerprintBrowserDownloadProgress {
            phase: "resolving".to_string(),
            version: None,
            downloaded_bytes: 0,
            total_bytes: None,
            percent: None,
            message: Some(format!("正在查询 {repo_label} 最新版本...")),
        },
    );

    let client = reqwest::Client::builder()
        .user_agent("flint-desktop-fingerprint-browser/1.0")
        .connect_timeout(Duration::from_secs(20))
        .build()
        .map_err(|e| format!("Failed to initialize HTTP client: {e}"))?;

    let releases: Vec<GitHubRelease> = client
        .get(releases_api)
        .send()
        .await
        .map_err(|e| format!("Failed to query GitHub Releases: {e}"))?
        .error_for_status()
        .map_err(|e| format!("GitHub Releases API returned error: {e}"))?
        .json()
        .await
        .map_err(|e| format!("Failed to parse GitHub Releases response: {e}"))?;

    let asset_filter = |name: &str| match engine {
        BrowserEngineKind::Camoufox => camoufox_asset_matches(name),
        BrowserEngineKind::Chromium => asset_matches_host(name),
    };

    let (release_tag, asset_name, asset_url, asset_size) = releases
        .into_iter()
        .filter(|r| !r.draft)
        .find_map(|r| {
            r.assets
                .into_iter()
                .find(|a| asset_filter(&a.name))
                .map(|a| (r.tag_name, a.name, a.browser_download_url, a.size))
        })
        .ok_or_else(|| format!("No matching {repo_label} release asset found for this OS"))?;

    let download_url = apply_mirror_prefix(&asset_url, mirror);
    let user_data_dir = resolve_user_data_dir();
    let runtime_root = resolve_engine_runtime_root(&user_data_dir, engine);
    let staging_dir = runtime_root.join(format!(".staging-{}", uuid::Uuid::new_v4().simple()));
    std::fs::create_dir_all(&staging_dir).map_err(|e| e.to_string())?;
    let archive_path = staging_dir.join(&asset_name);

    let result: Result<KernelManifest, String> = async {
        emit_progress(
            app.as_ref(),
            FingerprintBrowserDownloadProgress {
                phase: "downloading".to_string(),
                version: Some(release_tag.clone()),
                downloaded_bytes: 0,
                total_bytes: (asset_size > 0).then_some(asset_size),
                percent: Some(0.0),
                message: Some(format!("正在下载 {asset_name} ({release_tag})")),
            },
        );

        let mut resp = client
            .get(&download_url)
            .send()
            .await
            .map_err(|e| format!("Failed to download kernel archive: {e}"))?
            .error_for_status()
            .map_err(|e| format!("Kernel download returned error: {e}"))?;

        let total_bytes = resp
            .content_length()
            .or_else(|| (asset_size > 0).then_some(asset_size));
        let mut out = std::fs::File::create(&archive_path).map_err(|e| e.to_string())?;
        let mut downloaded: u64 = 0;
        let mut last_emit = Instant::now();

        while let Some(chunk) = resp
            .chunk()
            .await
            .map_err(|e| format!("Download stream interrupted: {e}"))?
        {
            out.write_all(&chunk).map_err(|e| e.to_string())?;
            downloaded = downloaded.saturating_add(chunk.len() as u64);
            if last_emit.elapsed() >= Duration::from_millis(200) {
                let percent = total_bytes
                    .filter(|t| *t > 0)
                    .map(|t| ((downloaded as f64 / t as f64) * 100.0).min(100.0));
                emit_progress(
                    app.as_ref(),
                    FingerprintBrowserDownloadProgress {
                        phase: "downloading".to_string(),
                        version: Some(release_tag.clone()),
                        downloaded_bytes: downloaded,
                        total_bytes,
                        percent,
                        message: Some(format!("正在下载 {asset_name}")),
                    },
                );
                last_emit = Instant::now();
            }
        }
        out.flush().map_err(|e| e.to_string())?;
        drop(out);

        emit_progress(
            app.as_ref(),
            FingerprintBrowserDownloadProgress {
                phase: "extracting".to_string(),
                version: Some(release_tag.clone()),
                downloaded_bytes: downloaded,
                total_bytes,
                percent: Some(100.0),
                message: Some("下载完成，正在解压内核...".to_string()),
            },
        );

        let extract_dir = staging_dir.join("extracted");
        let archive_clone = archive_path.clone();
        let extract_clone = extract_dir.clone();
        tokio::task::spawn_blocking(move || extract_archive(&archive_clone, &extract_clone))
            .await
            .map_err(|e| e.to_string())??;

        let extracted_exe = match engine {
            BrowserEngineKind::Camoufox => find_camoufox_executable(&extract_dir),
            BrowserEngineKind::Chromium => find_chromium_executable(&extract_dir),
        }
        .ok_or_else(|| match engine {
            BrowserEngineKind::Camoufox => {
                "Extracted archive did not contain a recognizable Camoufox executable (`camoufox.exe` / `firefox.exe`)".to_string()
            }
            BrowserEngineKind::Chromium => {
                "Extracted archive did not contain a recognizable Chromium executable".to_string()
            }
        })?;
        let rel_exe = extracted_exe
            .strip_prefix(&extract_dir)
            .map_err(|e| e.to_string())?
            .to_path_buf();

        // Stop any running instances before swapping an identical version directory.
        runtime.stop_all();

        let final_dir = runtime_root.join(&release_tag);
        if final_dir.exists() {
            std::fs::remove_dir_all(&final_dir).map_err(|e| e.to_string())?;
        }
        std::fs::rename(&extract_dir, &final_dir).map_err(|e| e.to_string())?;

        let final_exe = final_dir.join(&rel_exe);
        let manifest = KernelManifest {
            version: release_tag.clone(),
            tag: release_tag.clone(),
            executable_path: final_exe.to_string_lossy().to_string(),
            install_dir: final_dir.to_string_lossy().to_string(),
            source: KernelSource::ManagedRelease,
            source_url: Some(download_url),
            sha256: None,
            installed_at: chrono::Utc::now().to_rfc3339(),
        };
        save_active_manifest_for_engine(&user_data_dir, engine, &manifest)?;

        // Enable managed fingerprint browser automatically on successful install.
        let mut next_ai: AIConfig = config_service
            .get_config(Some("ai"))
            .await
            .map_err(|e| e.to_string())?;
        next_ai.fingerprint_browser.enabled = true;
        next_ai.fingerprint_browser.auto_install_on_startup = true;
        config_service
            .set_config("ai.fingerprint_browser", next_ai.fingerprint_browser)
            .await
            .map_err(|e| e.to_string())?;

        emit_progress(
            app.as_ref(),
            FingerprintBrowserDownloadProgress {
                phase: "completed".to_string(),
                version: Some(release_tag.clone()),
                downloaded_bytes: downloaded,
                total_bytes,
                percent: Some(100.0),
                message: Some(format!("指纹浏览器内核 {release_tag} 安装完成")),
            },
        );

        info!(
            "Installed {} {} at {}",
            engine, manifest.version, manifest.executable_path
        );
        Ok(manifest)
    }
    .await;

    let _ = std::fs::remove_dir_all(&staging_dir);
    if let Err(err) = &result {
        emit_progress(
            app.as_ref(),
            FingerprintBrowserDownloadProgress {
                phase: "error".to_string(),
                version: Some(release_tag),
                downloaded_bytes: 0,
                total_bytes: None,
                percent: None,
                message: Some(err.clone()),
            },
        );
    }
    result
}

fn allocate_loopback_port() -> Result<u16, String> {
    let listener = TcpListener::bind(("127.0.0.1", 0))
        .map_err(|e| format!("Failed to reserve loopback CDP port: {e}"))?;
    let port = listener
        .local_addr()
        .map_err(|e| format!("Failed to read reserved port: {e}"))?
        .port();
    drop(listener);
    Ok(port)
}

fn build_loopback_cdp_client(timeout: Duration) -> Result<reqwest::Client, String> {
    reqwest::Client::builder()
        .no_proxy()
        .timeout(timeout)
        .build()
        .map_err(|e| format!("Failed to create CDP HTTP client: {e}"))
}

async fn probe_cdp_ws_endpoint(port: u16, timeout: Duration) -> Option<String> {
    let client = build_loopback_cdp_client(Duration::from_millis(800)).ok()?;
    let url = format!("http://127.0.0.1:{port}/json/version");
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Ok(resp) = client.get(&url).send().await {
            if resp.status().is_success() {
                if let Ok(json) = resp.json::<serde_json::Value>().await {
                    if let Some(ws) = json
                        .get("webSocketDebuggerUrl")
                        .and_then(|v| v.as_str())
                        .map(|s| s.to_string())
                    {
                        return Some(ws);
                    }
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    None
}

/// TCP loopback readiness probe for the Camoufox WebDriver BiDi debugging port
/// (Firefox serves no Chromium-style `/json/version` endpoint).
async fn probe_bidi_port_ready(port: u16, timeout: Duration) -> bool {
    let addr = std::net::SocketAddr::from(([127, 0, 0, 1], port));
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if tokio::net::TcpStream::connect(addr).await.is_ok() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    false
}

pub async fn launch_profile(
    config_service: &Arc<ConfigService>,
    profile_id: Option<&str>,
    mode: LaunchMode,
    headed: bool,
    initial_url: Option<&str>,
) -> Result<RunningBrowserInstance, String> {
    let ai: AIConfig = config_service
        .get_config(Some("ai"))
        .await
        .map_err(|e| e.to_string())?;
    let user_data_dir = resolve_user_data_dir();
    let (executable, _, _, effective_engine) = resolve_effective_kernel_for_engine(
        &user_data_dir,
        ai.fingerprint_browser.engine,
        ai.fingerprint_browser.custom_executable_path.as_deref(),
    )
    .ok_or_else(|| {
        "Fingerprint browser kernel is not installed. Please install or import it in Settings -> Browser & Desktop Control.".to_string()
    })?;

    let store = FingerprintProfileStore::new(user_data_dir);
    let target_id = profile_id
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(&ai.fingerprint_browser.default_profile_id);
    let profile = store
        .get_profile(target_id)?
        .ok_or_else(|| format!("Fingerprint profile not found: {target_id}"))?;

    let runtime = global_fingerprint_browser_runtime();
    runtime
        .prune(ai.fingerprint_browser.idle_timeout_secs)
        .await?;

    struct Reservation<'a>(&'a FingerprintBrowserRuntime, &'a str);
    impl Drop for Reservation<'_> {
        fn drop(&mut self) {
            self.0
                .launching
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(self.1);
        }
    }
    let stop = tokio_util::sync::CancellationToken::new();
    {
        let mut pending = runtime.launching.lock().unwrap_or_else(|e| e.into_inner());
        if pending.contains_key(&profile.id) {
            return Err("Browser profile is already starting".into());
        }
        pending.insert(profile.id.clone(), stop.clone());
    }
    let _reservation = Reservation(&runtime, &profile.id);
    // Reuse an already-running compatible instance for the same profile.
    if let Ok(mut map) = runtime.instances.lock() {
        if let Some(existing) = map.get_mut(&profile.id) {
            if existing.info.mode == mode
                && existing.info.effective_engine() == effective_engine
                && (mode == LaunchMode::Cdp || existing.info.headed == headed)
            {
                if stop.is_cancelled() {
                    return Err("Browser launch cancelled".into());
                }
                existing.last_used_at = Instant::now();
                return Ok(existing.info.clone());
            }
        }
    }
    // Stop any previous instance for this profile so the `--user-data-dir` lock is released.
    runtime.stop_ready(&profile.id)?;

    let profile_dir = store.user_data_dir_for(&profile.id);
    std::fs::create_dir_all(&profile_dir).map_err(|e| e.to_string())?;

    let effective_headed = match mode {
        LaunchMode::Login => true,
        LaunchMode::Cdp => headed,
    };
    let cdp_port = match mode {
        LaunchMode::Cdp => Some(allocate_loopback_port()?),
        LaunchMode::Login => None,
    };

    let headless = !effective_headed;
    let (args, engine_env) = if effective_engine == BrowserEngineKind::Camoufox {
        let plan = build_camoufox_launch_plan(&profile, &profile_dir, cdp_port, mode, headless);
        let mut args = plan.args;
        // Firefox-style positional initial navigation URL (sanitized upstream).
        if let Some(url) = initial_url
            .map(str::trim)
            .filter(|s| !s.is_empty() && !s.starts_with('-'))
        {
            args.push(url.to_string());
        }
        (args, plan.env)
    } else {
        (
            build_chromium_launch_args(&profile, &profile_dir, cdp_port, headless, initial_url),
            Vec::new(),
        )
    };

    let mut cmd = process_manager::create_command(&executable);
    cmd.args(&args)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    for (key, value) in &engine_env {
        cmd.env(key, value);
    }

    if stop.is_cancelled() {
        return Err("Browser launch cancelled".into());
    }
    let mut child = OwnedBrowser::spawn(&mut cmd)
        .map_err(|e| format!("Failed to spawn fingerprint Chromium: {e}"))?;
    let pid = child.root.id();

    let (cdp_url, ws_endpoint, bidi_url, protocol) = if let Some(port) = cdp_port {
        let base_url = format!("http://127.0.0.1:{port}");
        if effective_engine == BrowserEngineKind::Camoufox {
            let ready = tokio::select! {
                _ = stop.cancelled() => return Err("Browser launch cancelled".into()),
                ready = probe_bidi_port_ready(port, Duration::from_secs(15)) => ready,
            };
            if !ready {
                return Err("Camoufox WebDriver BiDi startup timed out".into());
            }
            (
                Some(base_url),
                None,
                ready.then(|| bidi_url_for_port(port)),
                Some(BROWSER_PROTOCOL_BIDI.to_string()),
            )
        } else {
            let ws = tokio::select! {
                _ = stop.cancelled() => return Err("Browser launch cancelled".into()),
                ws = probe_cdp_ws_endpoint(port, Duration::from_secs(15)) => ws,
            };
            if ws.is_none() {
                return Err("Chromium CDP startup timed out".into());
            }
            (
                Some(base_url),
                ws,
                None,
                Some(BROWSER_PROTOCOL_CDP.to_string()),
            )
        }
    } else {
        (None, None, None, Some(BROWSER_PROTOCOL_CDP.to_string()))
    };

    let info = RunningBrowserInstance {
        profile_id: profile.id.clone(),
        profile_name: profile.name.clone(),
        pid,
        mode,
        headed: effective_headed,
        cdp_port,
        cdp_url,
        ws_endpoint,
        engine: Some(effective_engine),
        bidi_url,
        protocol,
        user_data_dir: profile_dir.to_string_lossy().to_string(),
        started_at: chrono::Utc::now().to_rfc3339(),
    };

    {
        let _pending = runtime.launching.lock().unwrap_or_else(|e| e.into_inner());
        if stop.is_cancelled() || !child.running(cdp_port) {
            return Err("Browser launch stopped".into());
        }
        let mut map = runtime
            .instances
            .lock()
            .map_err(|_| "Browser runtime lock poisoned")?;
        map.insert(
            profile.id.clone(),
            ManagedChild {
                child,
                info: info.clone(),
                last_used_at: Instant::now(),
            },
        );
    }

    info!(
        "Launched fingerprint browser profile '{}' ({:?}, engine {}, pid {}, cdp={:?})",
        info.profile_id, info.mode, effective_engine, info.pid, info.cdp_url
    );
    Ok(info)
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CdpTargetEntry {
    id: String,
    #[serde(rename = "type")]
    target_type: String,
    #[serde(default)]
    title: String,
    #[serde(default)]
    url: String,
    #[serde(default)]
    web_socket_debugger_url: Option<String>,
}

/// Ensures the requested fingerprint profile is running in CDP mode and returns
/// a DevTools page target WebSocket URL ready for in-app live Screencast.
pub async fn open_preview_target(
    config_service: &Arc<ConfigService>,
    profile_id: Option<&str>,
    url: &str,
    existing_target_id: Option<&str>,
) -> Result<PreviewTargetInfo, String> {
    let instance = launch_profile(config_service, profile_id, LaunchMode::Cdp, false, None).await?;
    if instance.effective_engine() != BrowserEngineKind::Chromium {
        return Err(format!(
            "Live CDP preview requires the Chromium fingerprint browser engine (active engine is '{}')",
            instance.effective_engine().as_str()
        ));
    }
    let port = instance
        .cdp_port
        .ok_or_else(|| "Fingerprint browser CDP port unavailable".to_string())?;
    let cdp_url = instance
        .cdp_url
        .clone()
        .unwrap_or_else(|| format!("http://127.0.0.1:{port}"));

    let client = build_loopback_cdp_client(Duration::from_secs(6))?;

    let list_url = format!("{cdp_url}/json/list");
    let targets: Vec<CdpTargetEntry> = client
        .get(&list_url)
        .send()
        .await
        .map_err(|e| format!("Failed to query CDP targets: {e}"))?
        .error_for_status()
        .map_err(|e| format!("CDP /json/list returned error: {e}"))?
        .json()
        .await
        .map_err(|e| format!("Failed to parse CDP /json/list: {e}"))?;

    let page_targets: Vec<CdpTargetEntry> = targets
        .into_iter()
        .filter(|t| t.target_type == "page" && t.web_socket_debugger_url.is_some())
        .collect();

    // 1. Reuse explicitly requested target if still alive.
    if let Some(wanted_id) = existing_target_id.map(str::trim).filter(|s| !s.is_empty()) {
        if let Some(found) = page_targets.iter().find(|t| t.id == wanted_id) {
            return Ok(PreviewTargetInfo {
                profile_id: instance.profile_id,
                cdp_port: port,
                cdp_url,
                target_id: found.id.clone(),
                page_ws_url: found.web_socket_debugger_url.clone().unwrap_or_default(),
                url: found.url.clone(),
                title: found.title.clone(),
            });
        }
    }

    // 2. Reuse a fresh blank tab so we don't accumulate empty tabs.
    if let Some(blank) = page_targets.iter().find(|t| {
        t.url.is_empty()
            || t.url == "about:blank"
            || t.url.starts_with("chrome://newtab")
            || t.url == url
    }) {
        return Ok(PreviewTargetInfo {
            profile_id: instance.profile_id,
            cdp_port: port,
            cdp_url,
            target_id: blank.id.clone(),
            page_ws_url: blank.web_socket_debugger_url.clone().unwrap_or_default(),
            url: blank.url.clone(),
            title: blank.title.clone(),
        });
    }

    // 3. Create a new page tab via PUT /json/new?<encoded_url> (Chromium 111+ requires PUT).
    let encoded_url = urlencoding::encode(url);
    let new_url = format!("{cdp_url}/json/new?{encoded_url}");
    let created_resp = match client.put(&new_url).send().await {
        Ok(resp) if resp.status().is_success() => resp,
        _ => client
            .get(&new_url)
            .send()
            .await
            .map_err(|e| format!("Failed to open new CDP tab: {e}"))?
            .error_for_status()
            .map_err(|e| format!("CDP /json/new returned error: {e}"))?,
    };
    let created: CdpTargetEntry = created_resp
        .json()
        .await
        .map_err(|e| format!("Failed to parse CDP /json/new response: {e}"))?;
    let page_ws_url = created
        .web_socket_debugger_url
        .ok_or_else(|| "CDP target missing webSocketDebuggerUrl".to_string())?;

    Ok(PreviewTargetInfo {
        profile_id: instance.profile_id,
        cdp_port: port,
        cdp_url,
        target_id: created.id,
        page_ws_url,
        url: created.url,
        title: created.title,
    })
}

pub async fn close_preview_target(profile_id: &str, target_id: &str) -> Result<bool, String> {
    let runtime = global_fingerprint_browser_runtime();
    let port = {
        let map = runtime
            .instances
            .lock()
            .map_err(|_| "Fingerprint browser runtime lock poisoned".to_string())?;
        map.get(profile_id).and_then(|m| m.info.cdp_port)
    };
    let Some(port) = port else {
        return Ok(false);
    };
    let client = build_loopback_cdp_client(Duration::from_secs(3))?;
    let close_url = format!("http://127.0.0.1:{port}/json/close/{target_id}");
    let ok = client
        .get(&close_url)
        .send()
        .await
        .map(|r| r.status().is_success())
        .unwrap_or(false);
    Ok(ok)
}

pub fn open_runtime_dir() -> Result<String, String> {
    let dir = resolve_runtime_root(&resolve_user_data_dir());
    std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
    let path_str = dir.to_string_lossy().to_string();

    #[cfg(target_os = "windows")]
    {
        process_manager::create_command("explorer")
            .arg(&dir)
            .spawn()
            .map_err(|e| e.to_string())?;
    }
    #[cfg(target_os = "macos")]
    {
        process_manager::create_command("open")
            .arg(&dir)
            .spawn()
            .map_err(|e| e.to_string())?;
    }
    #[cfg(all(not(target_os = "windows"), not(target_os = "macos")))]
    {
        process_manager::create_command("xdg-open")
            .arg(&dir)
            .spawn()
            .map_err(|e| e.to_string())?;
    }

    Ok(path_str)
}
