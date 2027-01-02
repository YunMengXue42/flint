//! Managed desktop runtime for `adryfish/fingerprint-chromium` inside `flint-daemon`.
//!
//! Zero-Tauri equivalent of `src/apps/desktop/src/fingerprint_browser_runtime.rs`,
//! sharing domain types, CLI flag builders, and canonical persistence helpers from
//! `openbitfun_core::service::fingerprint_browser`:
//! - Managed kernel manifest: `<user_data_dir>/runtimes/fingerprint-chromium/active.json`
//! - Isolated profiles store: `<user_data_dir>/fingerprint-browser/profiles.json`
//! - Profile user data dirs:  `<user_data_dir>/fingerprint-browser/profiles/<profile_id>`
//! - Settings in `app.json`:  `ai.fingerprint_browser`

use std::collections::{HashMap, VecDeque};
use std::io::{self, Read, Write};
use std::net::TcpListener;
use std::path::{Component, Path, PathBuf};
use std::process::{Child, ExitStatus, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use log::{info, warn};
use openbitfun_core::service::config::types::FingerprintBrowserConfig;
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
use openbitfun_core::service::remote_connect::ensure_rustls_crypto_provider;
use openbitfun_core::util::process_manager;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::config::ConfigStore;
use crate::extensions::owned_process::{spawn_std, TreeGuard};
use crate::DaemonEventBus;

pub const FINGERPRINT_BROWSER_PROGRESS_EVENT: &str = "fingerprint-browser:download-progress";
const GITHUB_RELEASES_API: &str =
    "https://api.github.com/repos/adryfish/fingerprint-chromium/releases?per_page=10";
// `daijro/camoufox` was renamed to `daijro/camoucat` (GitHub redirects the
// old API path, but asset names changed to `camoucat-<ver>-...` too).
const CAMOUFOX_GITHUB_RELEASES_API: &str =
    "https://api.github.com/repos/daijro/camoucat/releases?per_page=10";
const CAMOUFOX_REPO_LABEL: &str = "daijro/camoucat";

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

// Only a tree handle returned by a local spawn confers process ownership.
// A profile id, executable, reported PID or attached Slipwing route does not.
enum BrowserProcess {
    Owned {
        root: Child,
        tree: TreeGuard,
    },
    // The older status RPC fixture supplies an already-waited std Child.
    // Never adopt a live child that was not born in one of our trees.
    #[cfg(test)]
    ExitedFixture(ExitStatus),
}

impl BrowserProcess {
    fn try_wait(&mut self, cdp_port: Option<u16>) -> io::Result<Option<ExitStatus>> {
        match self {
            #[cfg(unix)]
            Self::Owned { root, tree } => {
                let _ = cdp_port;
                // Reaping the last group member frees its PGID for reuse. Disarm
                // the guard while the unreaped root still reserves that number.
                if !root_exited_without_reaping(root)? {
                    return Ok(None);
                }
                tree.terminate()?;
                root.wait().map(Some)
            }
            #[cfg(windows)]
            Self::Owned { root, tree } => {
                let Some(status) = root.try_wait()? else {
                    return Ok(None);
                };
                // On Windows, Chromium's outer launcher process may relaunch the real
                // browser process inside our inherited JobObject and exit cleanly (code 0).
                // For CDP launches, treat that clean handoff as still running while the
                // JobObject holds live processes and the assigned CDP port stays reachable.
                if status.success() {
                    if let Some(port) = cdp_port {
                        if tree.has_live_processes().unwrap_or(false) && cdp_port_accepting(port) {
                            return Ok(None);
                        }
                    } else if tree.has_live_processes().unwrap_or(false) {
                        // Headed login windows have no debugging port; keep tracking the
                        // inherited JobObject when a Windows outer launcher (Camoufox /
                        // Chromium) hands off to the real browser process and exits 0.
                        return Ok(None);
                    }
                }
                Ok(Some(status))
            }
            #[cfg(all(not(unix), not(windows)))]
            Self::Owned { root, .. } => {
                let _ = cdp_port;
                root.try_wait()
            }
            #[cfg(test)]
            Self::ExitedFixture(status) => {
                let _ = cdp_port;
                Ok(Some(*status))
            }
        }
    }

    fn terminate(&mut self) -> io::Result<()> {
        match self {
            Self::Owned { root, tree } => {
                tree.terminate()?;
                root.wait().map(|_| ())
            }
            #[cfg(test)]
            Self::ExitedFixture(_) => Ok(()),
        }
    }
}

// Child::try_wait reaps on Unix. Observe only the still-owned child's state;
// never reconstruct a process handle or a signal target from a numeric PID.
#[cfg(any(target_os = "linux", target_os = "android"))]
fn root_exited_without_reaping(root: &Child) -> io::Result<bool> {
    let stat = std::fs::read(format!("/proc/{}/stat", root.id()))?;
    // The parenthesized command may contain spaces, ')' and non-UTF-8 bytes.
    let state = stat
        .rsplit(|b| *b == b')')
        .next()
        .and_then(|fields| fields.strip_prefix(b" "))
        .and_then(|fields| fields.first())
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing child process state"))?;
    Ok(matches!(state, b'Z' | b'X'))
}

#[cfg(all(unix, not(any(target_os = "linux", target_os = "android"))))]
fn root_exited_without_reaping(root: &Child) -> io::Result<bool> {
    let output = process_manager::create_command("/bin/ps")
        .args(["-o", "stat=", "-p", &root.id().to_string()])
        .output()?;
    if output.status.success() {
        if let Some(state) = output.stdout.iter().find(|b| !b.is_ascii_whitespace()) {
            return Ok(*state == b'Z');
        }
    }
    Err(io::Error::other("cannot query owned browser process state"))
}

struct ManagedChild {
    child: BrowserProcess,
    info: RunningBrowserInstance,
    /// Last time this instance was launched, reused, or explicitly touched by
    /// an agent session. Idle sweeps recycle instances whose last use is older
    /// than the configured `idle_timeout_secs` (profile data stays on disk).
    last_used_at: Instant,
}

impl ManagedChild {
    fn touch(&mut self) {
        self.last_used_at = Instant::now();
    }
}

type LaunchResult = Result<RunningBrowserInstance, String>;
type LaunchWait = tokio::sync::watch::Receiver<Option<LaunchResult>>;

struct LaunchAttempt {
    mode: LaunchMode,
    headed: bool,
    engine: Option<BrowserEngineKind>,
    result: tokio::sync::watch::Sender<Option<LaunchResult>>,
}

enum BrowserSlot {
    Starting {
        attempt: Arc<LaunchAttempt>,
        process: Option<ManagedChild>,
    },
    Ready(ManagedChild),
}

impl BrowserSlot {
    fn stop(&mut self) -> Result<(), String> {
        let process = match self {
            Self::Starting { attempt, process } => {
                // Cancel publication even if reaping fails and the slot has to
                // remain owned for a subsequent stop. Waiters must not hang
                // after the launching RPC future is dropped.
                if attempt.result.borrow().is_none() {
                    attempt
                        .result
                        .send_replace(Some(Err("Fingerprint browser startup was stopped".into())));
                }
                process.as_mut()
            }
            Self::Ready(p) => Some(p),
        };
        if let Some(p) = process {
            // The browser root may have exited while its renderers are still
            // running. Terminate the owned tree even when try_wait saw an exit.
            p.child.terminate().map_err(|e| {
                format!(
                    "Failed to stop fingerprint Chromium profile '{}': {e}",
                    p.info.profile_id
                )
            })?;
        }
        Ok(())
    }
}

enum LaunchReservation<'a> {
    Ready(RunningBrowserInstance),
    Wait(LaunchWait),
    Owner(LaunchGuard<'a>),
}

// The reservation owns cleanup even when the launching RPC future is dropped.
struct LaunchGuard<'a> {
    runtime: &'a DaemonFingerprintBrowserRuntime,
    profile: String,
    attempt: Arc<LaunchAttempt>,
}

impl LaunchGuard<'_> {
    fn with_slot<T>(
        &self,
        f: impl FnOnce(&mut Option<ManagedChild>) -> Result<T, String>,
    ) -> Result<T, String> {
        let mut slots = self
            .runtime
            .instances
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        match slots.get_mut(&self.profile) {
            Some(BrowserSlot::Starting { attempt, process })
                if Arc::ptr_eq(attempt, &self.attempt) =>
            {
                f(process)
            }
            _ => Err("Fingerprint browser startup was stopped".into()),
        }
    }

    fn finish(&self, result: Result<Option<String>, String>) -> LaunchResult {
        let mut slots = self
            .runtime
            .instances
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let Some(slot @ BrowserSlot::Starting { .. }) = slots.get_mut(&self.profile) else {
            return Err("Fingerprint browser startup was stopped".into());
        };
        let BrowserSlot::Starting { attempt, process } = slot else {
            unreachable!()
        };
        if !Arc::ptr_eq(attempt, &self.attempt) {
            return Err("Fingerprint browser startup was superseded".into());
        }
        if let Some(Err(cancelled)) = attempt.result.borrow().as_ref() {
            return Err(cancelled.clone());
        }
        let result = result.and_then(|ws| {
            let managed = process
                .as_mut()
                .ok_or("Fingerprint Chromium was not spawned")?;
            if let Some(status) = managed
                .child
                .try_wait(managed.info.cdp_port)
                .map_err(|e| e.to_string())?
            {
                return Err(format!(
                    "Fingerprint Chromium exited during startup: {status}"
                ));
            }
            // The CDP `webSocketDebuggerUrl` only applies to chromium instances;
            // camoufox probes report the WebDriver BiDi session URL, which is
            // already stored on `bidi_url` and must not pollute `ws_endpoint`.
            if managed.info.protocol.as_deref() != Some(BROWSER_PROTOCOL_BIDI) {
                managed.info.ws_endpoint = ws;
            }
            Ok(managed.info.clone())
        });
        self.attempt.result.send_replace(Some(result.clone()));
        if result.is_ok() {
            *slot = BrowserSlot::Ready(process.take().expect("validated spawned process"));
        } else {
            slot.stop()?;
            slots.remove(&self.profile);
        }
        result
    }
}

impl Drop for LaunchGuard<'_> {
    fn drop(&mut self) {
        let mut slots = self
            .runtime
            .instances
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if let Some(slot) = slots.get_mut(&self.profile) {
            if matches!(slot, BrowserSlot::Starting { attempt, .. } if Arc::ptr_eq(attempt, &self.attempt))
            {
                match slot.stop() {
                    Ok(()) => {
                        slots.remove(&self.profile);
                    }
                    Err(e) => warn!("Failed to clean up fingerprint browser startup: {e}"),
                }
            }
        }
    }
}

async fn launch_outcome(mut wait: LaunchWait) -> LaunchResult {
    let ready = wait
        .wait_for(Option::is_some)
        .await
        .map_err(|_| "Fingerprint browser launch owner exited")?;
    ready.as_ref().expect("waited for result").clone()
}

struct InstallGuard {
    installing: Arc<AtomicBool>,
    staging: Option<PathBuf>,
}

impl Drop for InstallGuard {
    fn drop(&mut self) {
        if let Some(dir) = self.staging.take() {
            if let Err(err) = std::fs::remove_dir_all(&dir) {
                if err.kind() != std::io::ErrorKind::NotFound {
                    warn!(
                        "Failed to remove install staging directory {}: {err}",
                        dir.display()
                    );
                }
            }
        }
        self.installing.store(false, Ordering::SeqCst);
    }
}

struct InstallAttempt {
    guard: Arc<InstallGuard>,
    version: Option<String>,
}

impl InstallAttempt {
    fn finish<T>(
        self,
        result: Result<(T, FingerprintBrowserDownloadProgress), String>,
        emit: impl FnOnce(FingerprintBrowserDownloadProgress),
    ) -> Result<T, String> {
        // Listeners may immediately query status from the terminal event.
        drop(self.guard);
        match result {
            Ok((value, progress)) => {
                emit(progress);
                Ok(value)
            }
            Err(err) => {
                emit(FingerprintBrowserDownloadProgress {
                    phase: "error".to_string(),
                    version: self.version,
                    downloaded_bytes: 0,
                    total_bytes: None,
                    percent: None,
                    message: Some(err.clone()),
                });
                Err(err)
            }
        }
    }
}

/// Host-agnostic runtime managing the `fingerprint-chromium` kernel, profiles,
/// live CDP/login browser processes, and Slipwing environment injection.
pub struct DaemonFingerprintBrowserRuntime {
    user_data_dir: PathBuf,
    config_store: Arc<ConfigStore>,
    instances: StdMutex<HashMap<String, BrowserSlot>>,
    installing: Arc<AtomicBool>,
    browser_command: fn(&Path, &[String]) -> std::process::Command,
    #[cfg(all(test, unix))]
    inherit_fixture_port: bool,
}

impl Drop for DaemonFingerprintBrowserRuntime {
    fn drop(&mut self) {
        self.stop_all();
    }
}

impl DaemonFingerprintBrowserRuntime {
    pub fn new(user_data_dir: PathBuf, config_store: Arc<ConfigStore>) -> Self {
        Self {
            user_data_dir,
            config_store,
            instances: StdMutex::new(HashMap::new()),
            installing: Arc::new(AtomicBool::new(false)),
            #[cfg(all(test, unix))]
            inherit_fixture_port: false,
            browser_command: |exe, args| {
                let mut cmd = process_manager::create_command(exe);
                cmd.args(args);
                cmd
            },
        }
    }

    pub(crate) fn start_reaper(self: &Arc<Self>) {
        let weak = Arc::downgrade(self);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(15)).await;
                let Some(runtime) = weak.upgrade() else { break };
                if runtime.instances.lock().is_ok_and(|m| m.is_empty()) {
                    continue;
                }
                let cfg = runtime.load_config().await;
                let _ = tokio::task::spawn_blocking(move || {
                    runtime.prune_and_list_running_with_timeout(cfg.idle_timeout_secs)
                })
                .await;
            }
        });
    }

    pub fn user_data_dir(&self) -> &Path {
        &self.user_data_dir
    }

    pub fn runtime_dir(&self) -> PathBuf {
        resolve_runtime_root(&self.user_data_dir)
    }

    pub fn profiles_dir(&self) -> PathBuf {
        resolve_profiles_root(&self.user_data_dir)
    }

    pub fn profile_store(&self) -> FingerprintProfileStore {
        FingerprintProfileStore::new(self.user_data_dir.clone())
    }

    pub fn is_installing(&self) -> bool {
        self.installing.load(Ordering::SeqCst)
    }

    pub async fn load_config(&self) -> FingerprintBrowserConfig {
        match self
            .config_store
            .get_path(Some("ai.fingerprint_browser"))
            .await
        {
            Ok(val) => parse_fingerprint_browser_config(&val),
            Err(_) => FingerprintBrowserConfig::default(),
        }
    }

    pub async fn save_config(
        &self,
        cfg: &FingerprintBrowserConfig,
        events: &DaemonEventBus,
    ) -> Result<(), String> {
        let value = serde_json::to_value(cfg)
            .map_err(|e| format!("Failed to serialize ai.fingerprint_browser config: {e}"))?;
        self.config_store
            .set_path("ai.fingerprint_browser", value, events)
            .await
    }

    fn resolve_effective_kernel(
        &self,
        custom_executable_path: Option<&str>,
    ) -> Option<(PathBuf, KernelSource, Option<String>)> {
        self.resolve_effective_kernel_for_engine(
            BrowserEngineKind::Chromium,
            custom_executable_path,
        )
        .map(|(exe, src, ver, _)| (exe, src, ver))
    }

    /// Engine-aware kernel resolution with priority:
    /// 1. Explicit custom import (treated as the configured engine)
    /// 2. Managed per-engine install (`<runtimes>/<engine>/active.json`)
    /// 3. Camoufox-only fallback: existing `fingerprint-chromium` managed or
    ///    bundled install (auto-detected so old configs keep working until the
    ///    camoufox kernel is downloaded)
    /// 4. Legacy local `state.json` import (chromium)
    fn resolve_effective_kernel_for_engine(
        &self,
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

        if let Some(manifest) = load_active_manifest_for_engine(&self.user_data_dir, engine) {
            return Some((
                PathBuf::from(&manifest.executable_path),
                manifest.source,
                Some(manifest.version),
                engine,
            ));
        }

        if engine == BrowserEngineKind::Camoufox {
            if let Some((exe, src, ver)) = resolve_effective_executable_with_bundled(
                &self.user_data_dir,
                None,
                resolve_bundled_executable(),
            ) {
                return Some((exe, src, ver, BrowserEngineKind::Chromium));
            }
            if let Some(found) = load_legacy_state_executable(&self.user_data_dir) {
                return Some((found.0, found.1, found.2, BrowserEngineKind::Chromium));
            }
        }

        None
    }

    pub fn prune_and_list_running(&self) -> Vec<RunningBrowserInstance> {
        self.prune_and_list_running_with_timeout(0)
    }

    /// Prunes exited instances and recycles instances idle for more than
    /// `idle_timeout_secs` (0 disables idle recycling). Recycled profiles keep
    /// their on-disk isolated data dir and logins; only the process is stopped.
    pub fn prune_and_list_running_with_timeout(
        &self,
        idle_timeout_secs: u64,
    ) -> Vec<RunningBrowserInstance> {
        let now = Instant::now();
        let mut map = self.instances.lock().unwrap_or_else(|p| p.into_inner());
        let mut list = Vec::new();
        map.retain(|profile, slot| {
            let BrowserSlot::Ready(p) = slot else {
                return true;
            };
            let wisp_port = p
                .info
                .cdp_port
                .filter(|_| p.info.effective_engine() == BrowserEngineKind::Camoufox);
            match p.child.try_wait(p.info.cdp_port) {
                Ok(None) => {
                    if should_recycle_idle_instance(p.last_used_at, idle_timeout_secs, now)
                        && !flint_kernel::browser_guard::recent_bidi(
                            &self.user_data_dir.join("slipwing"),
                            wisp_port,
                            idle_timeout_secs,
                        )
                    {
                        info!(
                            "Recycling idle fingerprint browser profile '{}' after {}s without use",
                            profile, idle_timeout_secs
                        );
                        eprintln!(
                            "[flint-daemon] fingerprint_browser idle_recycle profile={profile} idle_timeout_secs={idle_timeout_secs}"
                        );
                        match slot.stop() {
                            Ok(()) => {
                                if let Some(port) = wisp_port {
                                    self.clear_wisp_route_for_port(port);
                                }
                                return false;
                            }
                            Err(e) => {
                                warn!("Failed to recycle idle fingerprint browser: {e}");
                                eprintln!(
                                    "[flint-daemon] fingerprint_browser idle_recycle_failed profile={profile} error={e}"
                                );
                                return true;
                            }
                        }
                    }
                    list.push(p.info.clone());
                }
                Ok(Some(exit_status)) => {
                    eprintln!(
                        "[flint-daemon] fingerprint_browser process_exited profile={profile} status={exit_status}"
                    );
                    match slot.stop() {
                        Ok(()) => {
                            if let Some(port) = wisp_port {
                                self.clear_wisp_route_for_port(port);
                            }
                            return false;
                        }
                        Err(e) => warn!("Failed to clean up exited fingerprint browser: {e}"),
                    }
                }
                Err(e) => warn!("Failed to query fingerprint browser profile '{profile}': {e}"),
            }
            // On cleanup/query failure keep ownership for retry, but don't
            // advertise a browser whose root is not known to be running.
            true
        });
        list.sort_by(|a, b| a.profile_id.cmp(&b.profile_id));
        list
    }

    /// Removes the saved Slipwing route only when it is the Wisp route for
    /// the stopped Camoufox instance, so a Chrome/Edge route is untouched.
    fn clear_wisp_route_for_port(&self, port: u16) {
        let home = self.user_data_dir.join("slipwing");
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
        let route_port = reqwest::Url::parse(bidi).ok().and_then(|u| u.port());
        if route_port == Some(port) {
            let _ = std::fs::remove_file(&route);
        }
    }

    pub fn stop_profile(&self, profile_id: &str) -> Result<bool, String> {
        let mut map = self.instances.lock().unwrap_or_else(|p| p.into_inner());
        let Some(slot) = map.get_mut(profile_id) else {
            return Ok(false);
        };
        let wisp_port = match slot {
            BrowserSlot::Ready(p) if p.info.effective_engine() == BrowserEngineKind::Camoufox => {
                p.info.cdp_port
            }
            _ => None,
        };
        slot.stop()?;
        map.remove(profile_id);
        drop(map);
        if let Some(port) = wisp_port {
            self.clear_wisp_route_for_port(port);
        }
        Ok(true)
    }

    pub fn stop_all(&self) {
        let mut ports = Vec::new();
        self.instances
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .retain(|_, slot| {
                if let BrowserSlot::Ready(p) = slot {
                    if p.info.effective_engine() == BrowserEngineKind::Camoufox {
                        if let Some(port) = p.info.cdp_port {
                            ports.push(port);
                        }
                    }
                }
                if let Err(e) = slot.stop() {
                    warn!("Failed to stop fingerprint browser: {e}");
                    return true;
                }
                false
            });
        for port in ports {
            self.clear_wisp_route_for_port(port);
        }
    }

    fn reserve(
        &self,
        id: &str,
        mode: LaunchMode,
        headed: bool,
        engine: Option<BrowserEngineKind>,
    ) -> Result<(LaunchReservation<'_>, bool), String> {
        let mut map = self.instances.lock().unwrap_or_else(|p| p.into_inner());
        let mut stopped_previous = false;
        if let Some(slot) = map.get_mut(id) {
            match slot {
                BrowserSlot::Starting { attempt, .. } => {
                    return if attempt.mode == mode
                        && (mode == LaunchMode::Cdp || attempt.headed == headed)
                        && (engine.is_none() || attempt.engine == engine)
                    {
                        Ok((LaunchReservation::Wait(attempt.result.subscribe()), false))
                    } else {
                        Err(format!(
                            "Fingerprint browser profile '{id}' is starting in another mode"
                        ))
                    };
                }
                BrowserSlot::Ready(p) => {
                    let engine_matches = engine
                        .map(|requested| p.info.effective_engine() == requested)
                        .unwrap_or(true);
                    if p.child
                        .try_wait(p.info.cdp_port)
                        .map_err(|e| e.to_string())?
                        .is_none()
                        && p.info.mode == mode
                        && (mode == LaunchMode::Cdp || p.info.headed == headed)
                        && engine_matches
                    {
                        // Reuse keeps the idle clock fresh.
                        p.touch();
                        return Ok((LaunchReservation::Ready(p.info.clone()), false));
                    }
                    slot.stop()?;
                    stopped_previous = true;
                }
            }
        }
        let attempt = Arc::new(LaunchAttempt {
            mode,
            headed,
            engine,
            result: tokio::sync::watch::channel(None).0,
        });
        map.insert(
            id.to_owned(),
            BrowserSlot::Starting {
                attempt: attempt.clone(),
                process: None,
            },
        );
        Ok((
            LaunchReservation::Owner(LaunchGuard {
                runtime: self,
                profile: id.to_owned(),
                attempt,
            }),
            stopped_previous,
        ))
    }

    #[cfg(test)]
    pub(crate) fn insert_running_child_for_test(
        &self,
        profile_id: String,
        info: RunningBrowserInstance,
        mut child: Child,
    ) {
        let status = child
            .try_wait()
            .unwrap()
            .expect("expected an exited test fixture");
        self.instances.lock().unwrap().insert(
            profile_id,
            BrowserSlot::Ready(ManagedChild {
                child: BrowserProcess::ExitedFixture(status),
                info,
                last_used_at: Instant::now(),
            }),
        );
    }

    /// Test-only: inserts a live owned child so idle-recycle sweeps can be
    /// exercised deterministically without an external browser binary.
    #[cfg(test)]
    pub(crate) fn insert_live_child_for_test(
        &self,
        profile_id: String,
        info: RunningBrowserInstance,
        root: Child,
        tree: TreeGuard,
    ) {
        self.instances.lock().unwrap().insert(
            profile_id,
            BrowserSlot::Ready(ManagedChild {
                child: BrowserProcess::Owned { root, tree },
                info,
                last_used_at: Instant::now(),
            }),
        );
    }

    #[cfg(test)]
    pub(crate) fn set_last_used_for_test(&self, profile_id: &str, last_used_at: Instant) {
        if let Some(BrowserSlot::Ready(p)) = self.instances.lock().unwrap().get_mut(profile_id) {
            p.last_used_at = last_used_at;
        }
    }

    /// Computes Slipwing / `agent-browser` environment variables when the
    /// fingerprint browser kernel is enabled, installed, and opted in for Slipwing.
    pub async fn resolve_slipwing_env(&self) -> Vec<(String, String)> {
        let cfg = self.load_config().await;
        if !cfg.enabled || !cfg.use_with_slipwing {
            return Vec::new();
        }
        let Some((executable, _, _, effective_engine)) = self
            .resolve_effective_kernel_for_engine(cfg.engine, cfg.custom_executable_path.as_deref())
        else {
            return Vec::new();
        };
        let store = self.profile_store();
        let Ok(profile) = store.resolve_default_profile(&cfg.default_profile_id) else {
            return Vec::new();
        };
        // Refresh the idle clock on active Slipwing/Wisp env resolution so
        // long-running automation tasks are never reaped mid-session.
        self.touch_profile(&profile.id);
        // A running camoufox instance of the same profile exposes its live
        // WebDriver BiDi port so the Wisp driver can attach to it directly.
        let bidi_port = self.running_bidi_port(&profile.id);
        build_slipwing_browser_env_for_engine_with_idle(
            effective_engine,
            &executable,
            &profile,
            bidi_port,
            cfg.idle_timeout_secs,
        )
    }

    fn running_bidi_port(&self, profile_id: &str) -> Option<u16> {
        let map = self.instances.lock().unwrap_or_else(|p| p.into_inner());
        match map.get(profile_id) {
            Some(BrowserSlot::Ready(p))
                if p.info.effective_engine() == BrowserEngineKind::Camoufox =>
            {
                p.info.cdp_port
            }
            _ => None,
        }
    }

    /// Touches the idle clock of a running instance (agent session activity).
    pub fn touch_profile(&self, profile_id: &str) {
        if let Some(slot) = self
            .instances
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get_mut(profile_id)
        {
            if let BrowserSlot::Ready(p) = slot {
                p.touch();
            }
        }
    }

    pub async fn get_status(
        &self,
        error: Option<String>,
    ) -> Result<FingerprintBrowserStatus, String> {
        let cfg = self.load_config().await;
        let runtime_dir = self.runtime_dir();
        let profiles_dir = self.profiles_dir();
        let store = self.profile_store();
        let profiles = tokio::task::spawn_blocking(move || store.ensure_default_and_list())
            .await
            .map_err(|e| format!("Failed to join fingerprint profiles task: {e}"))??;

        let effective = self
            .resolve_effective_kernel_for_engine(cfg.engine, cfg.custom_executable_path.as_deref());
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
        let running_instances = self.prune_and_list_running_with_timeout(cfg.idle_timeout_secs);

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
            installing: self.is_installing(),
            profiles,
            running_instances,
            engine: Some(status_engine),
            configured_engine: Some(cfg.engine),
            idle_timeout_secs: Some(cfg.idle_timeout_secs),
            error,
        })
    }

    pub async fn upsert_profile(
        &self,
        input: FingerprintProfileUpsert,
    ) -> Result<FingerprintProfile, String> {
        let store = self.profile_store();
        tokio::task::spawn_blocking(move || store.upsert_profile(input))
            .await
            .map_err(|e| format!("Failed to join upsert profile task: {e}"))?
    }

    pub async fn delete_profile(
        &self,
        profile_id: &str,
        remove_data_dir: bool,
        events: &DaemonEventBus,
    ) -> Result<(), String> {
        self.stop_profile(profile_id)?;
        let store = self.profile_store();
        let id_owned = profile_id.to_string();
        tokio::task::spawn_blocking(move || store.delete_profile(&id_owned, remove_data_dir))
            .await
            .map_err(|e| format!("Failed to join delete profile task: {e}"))??;

        let mut cfg = self.load_config().await;
        if cfg.default_profile_id == profile_id {
            cfg.default_profile_id = DEFAULT_FINGERPRINT_PROFILE_ID.to_string();
            self.save_config(&cfg, events).await?;
        }
        Ok(())
    }

    pub async fn set_default_profile(
        &self,
        profile_id: &str,
        events: &DaemonEventBus,
    ) -> Result<(), String> {
        let store = self.profile_store();
        let id_owned = profile_id.to_string();
        let exists = tokio::task::spawn_blocking(move || store.get_profile(&id_owned))
            .await
            .map_err(|e| format!("Failed to join profile lookup task: {e}"))??
            .is_some();
        if !exists {
            return Err(format!("Fingerprint profile not found: {profile_id}"));
        }
        let mut cfg = self.load_config().await;
        cfg.default_profile_id = profile_id.to_string();
        self.save_config(&cfg, events).await
    }

    pub async fn update_settings(
        &self,
        enabled: Option<bool>,
        use_with_slipwing: Option<bool>,
        download_mirror_prefix: Option<Option<String>>,
        engine: Option<BrowserEngineKind>,
        idle_timeout_secs: Option<u64>,
        events: &DaemonEventBus,
    ) -> Result<(), String> {
        let mut cfg = self.load_config().await;
        if let Some(v) = enabled {
            cfg.enabled = v;
        }
        if let Some(v) = use_with_slipwing {
            cfg.use_with_slipwing = v;
        }
        if let Some(mirror_opt) = download_mirror_prefix {
            cfg.download_mirror_prefix = mirror_opt
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty());
        }
        if let Some(next_engine) = engine {
            if next_engine != cfg.engine {
                // A custom import is engine-specific: a Chromium binary cannot
                // serve as the Camoufox kernel and vice versa. Drop conflicting
                // imports so the switch takes effect instead of launching the
                // wrong engine.
                let conflicting = cfg
                    .custom_executable_path
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .and_then(|custom| detect_engine_from_path(Path::new(custom)))
                    .is_some_and(|detected| detected != next_engine);
                if conflicting {
                    cfg.custom_executable_path = None;
                }
                cfg.engine = next_engine;
            }
        }
        if let Some(idle) = idle_timeout_secs {
            cfg.idle_timeout_secs = idle;
        }
        self.save_config(&cfg, events).await
    }

    pub async fn import_local_executable(
        &self,
        raw_path: &str,
        engine_override: Option<BrowserEngineKind>,
        events: &DaemonEventBus,
    ) -> Result<String, String> {
        let trimmed = raw_path.trim();
        if trimmed.is_empty() {
            return Err("Local executable path cannot be empty".to_string());
        }
        let path = Path::new(trimmed);

        let mut cfg = self.load_config().await;
        // Resolve the engine this import belongs to: explicit request wins,
        // otherwise the configured engine, otherwise auto-detect from the
        // path so importing a `camoufox.exe` while `chromium` is configured
        // adopts the matching engine instead of mislabeling the kernel.
        let mut target_engine = engine_override.unwrap_or(cfg.engine);
        if let Some(detected) = detect_engine_from_path(path) {
            if let Some(explicit) = engine_override {
                if explicit != detected {
                    return Err(format!(
                        "Import path points to a {detected} kernel but the request asked for {explicit}"
                    ));
                }
            } else if detected != cfg.engine {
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
            BrowserEngineKind::Chromium => format!(
                "Could not find Chromium executable (`chrome.exe` / `chrome`) at: {trimmed}"
            ),
        })?;
        let canonical = dunce::canonicalize(&resolved).unwrap_or(resolved);
        let canonical_str = canonical.to_string_lossy().to_string();

        cfg.custom_executable_path = Some(canonical_str.clone());
        cfg.engine = target_engine;
        cfg.enabled = true;
        self.save_config(&cfg, events).await?;

        info!(
            "Imported local fingerprint {target_engine} executable: {}",
            canonical_str
        );
        Ok(canonical_str)
    }

    pub async fn uninstall_kernel(
        &self,
        clear_custom_path: bool,
        events: &DaemonEventBus,
    ) -> Result<(), String> {
        self.stop_all();

        let engine = self.load_config().await.engine;
        let user_data_dir = self.user_data_dir.clone();
        tokio::task::spawn_blocking(move || -> Result<(), String> {
            if let Some(manifest) = load_active_manifest_for_engine(&user_data_dir, engine) {
                let install_dir = PathBuf::from(&manifest.install_dir);
                let runtime_root = resolve_engine_runtime_root(&user_data_dir, engine);
                if let Some(safe_install_dir) =
                    resolve_confined_uninstall_dir(&runtime_root, &install_dir)
                {
                    let _ = std::fs::remove_dir_all(&safe_install_dir);
                }
            }
            remove_active_manifest_for_engine(&user_data_dir, engine)?;
            if clear_custom_path {
                let legacy_state = resolve_profiles_root(&user_data_dir).join("state.json");
                if legacy_state.is_file() {
                    let _ = std::fs::remove_file(&legacy_state);
                }
            }
            Ok(())
        })
        .await
        .map_err(|e| format!("Failed to join uninstall task: {e}"))??;

        let mut cfg = self.load_config().await;
        if clear_custom_path {
            cfg.custom_executable_path = None;
        }
        let still_has_exe = self
            .resolve_effective_kernel_for_engine(cfg.engine, cfg.custom_executable_path.as_deref())
            .is_some();
        if !still_has_exe {
            cfg.enabled = false;
            cfg.auto_install_on_startup = false;
        }
        self.save_config(&cfg, events).await?;

        info!("Uninstalled managed {engine} kernel");
        Ok(())
    }

    pub async fn install_latest_kernel(
        &self,
        events: &DaemonEventBus,
        mirror_override: Option<String>,
    ) -> Result<KernelManifest, String> {
        if self
            .installing
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return Err("Fingerprint Chromium installation is already in progress".to_string());
        }
        let mut attempt = InstallAttempt {
            guard: Arc::new(InstallGuard {
                installing: Arc::clone(&self.installing),
                staging: None,
            }),
            version: None,
        };
        let result = self
            .install_kernel_inner(events, mirror_override, &mut attempt)
            .await;
        attempt.finish(result, |progress| emit_progress(events, progress))
    }

    async fn install_kernel_inner(
        &self,
        events: &DaemonEventBus,
        mirror_override: Option<String>,
        attempt: &mut InstallAttempt,
    ) -> Result<(KernelManifest, FingerprintBrowserDownloadProgress), String> {
        ensure_rustls_crypto_provider();

        let cfg = self.load_config().await;
        let engine = cfg.engine;
        let mirror = mirror_override
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or(cfg.download_mirror_prefix.as_deref())
            .map(str::to_string);

        let (releases_api, repo_label) = match engine {
            BrowserEngineKind::Camoufox => (CAMOUFOX_GITHUB_RELEASES_API, CAMOUFOX_REPO_LABEL),
            BrowserEngineKind::Chromium => (GITHUB_RELEASES_API, "adryfish/fingerprint-chromium"),
        };

        emit_progress(
            events,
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

        attempt.version = Some(release_tag.clone());
        let safe_release_tag = validate_release_path_segment(&release_tag, "release tag")?;
        let safe_asset_name = validate_release_path_segment(&asset_name, "release asset name")?;
        let download_url = apply_mirror_prefix(&asset_url, mirror.as_deref())?;
        let user_data_dir = self.user_data_dir.clone();
        let runtime_root = resolve_engine_runtime_root(&user_data_dir, engine);
        let staging_dir = runtime_root.join(format!(".staging-{}", uuid::Uuid::new_v4().simple()));
        Arc::get_mut(&mut attempt.guard)
            .expect("staging is registered before sharing the guard with extraction")
            .staging = Some(staging_dir.clone());
        std::fs::create_dir_all(&staging_dir).map_err(|e| e.to_string())?;
        let archive_path = staging_dir.join(&safe_asset_name);

        {
            emit_progress(
                events,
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
                        events,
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
                events,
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
            // A cancelled await does not stop spawn_blocking. Keep staging and the
            // install lock alive until the writer has actually stopped.
            let extraction_guard = Arc::clone(&attempt.guard);
            tokio::task::spawn_blocking(move || {
                let _guard = extraction_guard;
                extract_archive(&archive_clone, &extract_clone)
            })
            .await
            .map_err(|e| e.to_string())??;

            let extracted_exe = match engine {
                BrowserEngineKind::Camoufox => find_camoufox_executable(&extract_dir),
                BrowserEngineKind::Chromium => find_chromium_executable(&extract_dir),
            }
            .ok_or_else(|| match engine {
                BrowserEngineKind::Camoufox => {
                    "Extracted archive did not contain a recognizable Camoufox executable (`camoufox.exe` / `camoucat.exe` / `firefox.exe`)".to_string()
                }
                BrowserEngineKind::Chromium => {
                    "Extracted archive did not contain a recognizable Chromium executable".to_string()
                }
            })?;
            let rel_exe = extracted_exe
                .strip_prefix(&extract_dir)
                .map_err(|e| e.to_string())?
                .to_path_buf();

            self.stop_all();

            let final_dir = runtime_root.join(&safe_release_tag);
            match std::fs::symlink_metadata(&final_dir) {
                Ok(meta) => {
                    if is_reparse_or_symlink(&meta) {
                        return Err(format!(
                            "Refusing to overwrite symlink/reparse point at {}",
                            final_dir.display()
                        ));
                    }
                    let safe_existing = resolve_confined_uninstall_dir(&runtime_root, &final_dir)
                        .ok_or_else(|| {
                        format!(
                            "Refusing to overwrite unconfined target directory: {}",
                            final_dir.display()
                        )
                    })?;
                    std::fs::remove_dir_all(&safe_existing).map_err(|e| e.to_string())?;
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.to_string()),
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

            let mut next_cfg = self.load_config().await;
            next_cfg.enabled = true;
            next_cfg.auto_install_on_startup = true;
            self.save_config(&next_cfg, events).await?;

            info!(
                "Installed {} {} at {}",
                engine, manifest.version, manifest.executable_path
            );
            let completed = FingerprintBrowserDownloadProgress {
                phase: "completed".to_string(),
                version: Some(release_tag.clone()),
                downloaded_bytes: downloaded,
                total_bytes,
                percent: Some(100.0),
                message: Some(format!("指纹浏览器内核 {release_tag} 安装完成")),
            };
            Ok((manifest, completed))
        }
    }

    pub async fn launch_profile(
        &self,
        profile_id: Option<&str>,
        mode: LaunchMode,
        headed: bool,
        initial_url: Option<&str>,
    ) -> Result<RunningBrowserInstance, String> {
        self.launch_profile_with_engine(profile_id, mode, headed, initial_url, None)
            .await
    }

    pub async fn launch_profile_with_engine(
        &self,
        profile_id: Option<&str>,
        mode: LaunchMode,
        headed: bool,
        initial_url: Option<&str>,
        engine_override: Option<BrowserEngineKind>,
    ) -> Result<RunningBrowserInstance, String> {
        // An explicit profile is reservable before the first await. In particular,
        // stop cannot race an asynchronous settings/profile lookup and miss it.
        let (target_id, config) = match profile_id.map(str::trim).filter(|s| !s.is_empty()) {
            Some(id) => (id.to_owned(), None),
            None => {
                let cfg = self.load_config().await;
                (cfg.default_profile_id.clone(), Some(cfg))
            }
        };
        let effective_headed = mode == LaunchMode::Login || headed;
        let (guard, stopped_previous) =
            match self.reserve(&target_id, mode, effective_headed, engine_override)? {
                (LaunchReservation::Ready(info), _) => return Ok(info),
                (LaunchReservation::Wait(wait), _) => return launch_outcome(wait).await,
                (LaunchReservation::Owner(guard), stopped_previous) => (guard, stopped_previous),
            };
        let cfg = match config {
            Some(cfg) => cfg,
            None => self.load_config().await,
        };
        let result = self
            .spawn_reserved(
                &guard,
                &cfg,
                &self.profile_store(),
                mode,
                effective_headed,
                initial_url,
                engine_override,
                stopped_previous,
            )
            .await;
        guard.finish(result)
    }

    #[allow(clippy::too_many_arguments)]
    async fn spawn_reserved(
        &self,
        guard: &LaunchGuard<'_>,
        cfg: &FingerprintBrowserConfig,
        store: &FingerprintProfileStore,
        mode: LaunchMode,
        effective_headed: bool,
        initial_url: Option<&str>,
        engine_override: Option<BrowserEngineKind>,
        stopped_previous: bool,
    ) -> Result<Option<String>, String> {
        let target_id = &guard.profile;
        let requested_engine = engine_override.unwrap_or(cfg.engine);
        let resolved_kernel = self
            .resolve_effective_kernel_for_engine(
                requested_engine,
                cfg.custom_executable_path.as_deref(),
            )
            .or_else(|| {
                // Allow explicit `engine: "chromium"` override to also find legacy/bundled Chromium.
                if requested_engine == BrowserEngineKind::Chromium {
                    resolve_effective_executable_with_bundled(
                        &self.user_data_dir,
                        None,
                        resolve_bundled_executable(),
                    )
                    .or_else(|| load_legacy_state_executable(&self.user_data_dir))
                    .map(|(exe, src, ver)| (exe, src, ver, BrowserEngineKind::Chromium))
                } else {
                    None
                }
            });
        let (executable, _, _, effective_engine) = match resolved_kernel {
            Some(found) => {
                if let Some(explicit) = engine_override {
                    if found.3 != explicit {
                        return Err(format!(
                            "Requested fingerprint browser engine '{}' is not installed (active kernel is '{}'). Omit `engine` to use the configured browser.",
                            explicit.as_str(),
                            found.3.as_str()
                        ));
                    }
                }
                found
            }
            None => {
                if let Some(explicit) = engine_override {
                    if explicit != cfg.engine {
                        return Err(format!(
                            "Requested fingerprint browser engine '{}' is not installed (configured engine is '{}'). Omit `engine` to use the configured browser.",
                            explicit.as_str(),
                            cfg.engine.as_str()
                        ));
                    }
                }
                return Err(
                    "Fingerprint browser kernel is not installed. Please install or import it in Settings -> Browser & Desktop Control."
                        .to_string(),
                );
            }
        };

        let profile = {
            let store_clone = store.clone();
            let id_clone = target_id.clone();
            tokio::task::spawn_blocking(move || store_clone.get_profile(&id_clone))
                .await
                .map_err(|e| format!("Failed to join profile lookup task: {e}"))??
                .ok_or_else(|| format!("Fingerprint profile not found: {target_id}"))?
        };

        if &profile.id != target_id {
            return Err("Fingerprint profile identity changed during startup".into());
        }
        let profile_dir = store.user_data_dir_for(&profile.id);
        std::fs::create_dir_all(&profile_dir).map_err(|e| e.to_string())?;
        if stopped_previous && effective_engine == BrowserEngineKind::Camoufox {
            wait_for_camoufox_profile_unlock(&profile_dir, Duration::from_millis(1500)).await;
        }

        let validated_initial_url = validate_optional_browser_url(initial_url)?;
        // Offline test binaries can inherit the bound port; a real browser
        // accepts a port number only. Don't expose a listening socket in the
        // parent: the BiDi probe would otherwise pass before child startup.
        #[cfg(all(test, unix))]
        let fixture_socket = if self.inherit_fixture_port && mode == LaunchMode::Cdp {
            let socket = tokio::net::TcpSocket::new_v4().unwrap();
            socket.bind(([127, 0, 0, 1], 0).into()).unwrap();
            Some(socket)
        } else {
            None
        };
        let cdp_port = match mode {
            #[cfg(all(test, unix))]
            LaunchMode::Cdp if fixture_socket.is_some() => Some(
                fixture_socket
                    .as_ref()
                    .unwrap()
                    .local_addr()
                    .unwrap()
                    .port(),
            ),
            LaunchMode::Cdp => Some(allocate_loopback_port()?),
            LaunchMode::Login => None,
        };

        let headless = !effective_headed;
        let (args, engine_env) = if effective_engine == BrowserEngineKind::Camoufox {
            let plan = build_camoufox_launch_plan(&profile, &profile_dir, cdp_port, mode, headless);
            let mut args = plan.args;
            // Firefox-style positional initial navigation URL (sanitized).
            if let Some(url) = validated_initial_url.as_deref() {
                args.push(url.to_string());
            }
            (args, plan.env)
        } else {
            (
                build_chromium_launch_args(
                    &profile,
                    &profile_dir,
                    cdp_port,
                    headless,
                    validated_initial_url.as_deref(),
                ),
                Vec::new(),
            )
        };

        let mut cmd = (self.browser_command)(&executable, &args);
        cmd.stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        #[cfg(all(test, unix))]
        if let Some(socket) = fixture_socket {
            use std::os::fd::AsFd;
            let diagnostics = std::fs::File::create(profile_dir.join("fixture.stderr")).unwrap();
            cmd.stdin(Stdio::from(socket.as_fd().try_clone_to_owned().unwrap()))
                .stderr(Stdio::from(diagnostics))
                .env("FLINT_TEST_INHERIT_SOCKET", "1");
        }
        for (key, value) in &engine_env {
            cmd.env(key, value);
        }

        // Commit the child to the reserved slot in the same critical section as
        // spawn: stop can neither miss the process nor reap a later generation.
        guard.with_slot(|process| {
            let (root, tree) = spawn_std(&mut cmd)
                .map_err(|e| format!("Failed to spawn managed fingerprint Chromium: {e}"))?;
            let (bidi_url, protocol) = if effective_engine == BrowserEngineKind::Camoufox {
                (
                    cdp_port.map(bidi_url_for_port),
                    Some(BROWSER_PROTOCOL_BIDI.to_string()),
                )
            } else {
                (None, Some(BROWSER_PROTOCOL_CDP.to_string()))
            };
            let info = RunningBrowserInstance {
                profile_id: profile.id,
                profile_name: profile.name,
                pid: root.id(),
                mode,
                headed: effective_headed,
                cdp_port,
                cdp_url: cdp_port.map(|p| format!("http://127.0.0.1:{p}")),
                ws_endpoint: None,
                engine: Some(effective_engine),
                bidi_url,
                protocol,
                user_data_dir: profile_dir.to_string_lossy().into_owned(),
                started_at: chrono::Utc::now().to_rfc3339(),
            };
            *process = Some(ManagedChild {
                child: BrowserProcess::Owned { root, tree },
                info,
                last_used_at: Instant::now(),
            });
            Ok(())
        })?;
        // Command retains its configured stdio even after spawn. Only the child
        // should own the test socket while the readiness probe is running.
        #[cfg(all(test, unix))]
        drop(cmd);
        let Some(port) = cdp_port else {
            return Ok(None);
        };
        tokio::select! {
            _ = launch_outcome(guard.attempt.result.subscribe()) => Err("Fingerprint browser startup was stopped".into()),
            ws = probe_endpoint_for_engine(effective_engine, port, Duration::from_secs(15)) => ws.map(Some)
                .ok_or_else(|| match effective_engine {
                    BrowserEngineKind::Camoufox => format!(
                        "Camoufox WebDriver BiDi endpoint on port {port} was not ready within 15s. \
                         Another Camoufox process may still hold this profile lock; call \
                         fingerprint_browser_stop first or use another profileId (never spawn \
                         camoucat.exe manually or hand-write BiDi WebSocket scripts)."
                    ),
                    BrowserEngineKind::Chromium => format!(
                        "Fingerprint Chromium CDP endpoint on port {port} was not ready within 15s"
                    ),
                }),
        }
    }

    pub async fn open_preview_target(
        &self,
        profile_id: Option<&str>,
        url: &str,
        existing_target_id: Option<&str>,
    ) -> Result<PreviewTargetInfo, String> {
        let safe_url = validate_preview_navigation_url(url)?;
        let validated_existing_target_id = existing_target_id
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(validate_cdp_target_id)
            .transpose()?;
        let instance = self
            .launch_profile_with_engine(
                profile_id,
                LaunchMode::Cdp,
                false,
                None,
                Some(BrowserEngineKind::Chromium),
            )
            .await?;
        let port = instance
            .cdp_port
            .ok_or_else(|| "Fingerprint browser CDP port unavailable".to_string())?;
        let cdp_url = instance
            .cdp_url
            .clone()
            .unwrap_or_else(|| format!("http://127.0.0.1:{port}"));

        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(6))
            .build()
            .map_err(|e| format!("Failed to create CDP HTTP client: {e}"))?;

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

        if let Some(wanted_id) = validated_existing_target_id.as_deref() {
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

        if let Some(blank) = page_targets.iter().find(|t| {
            t.url.is_empty()
                || t.url == "about:blank"
                || t.url.starts_with("chrome://newtab")
                || t.url == safe_url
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

        let encoded_url = urlencoding::encode(&safe_url);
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

    pub async fn close_preview_target(
        &self,
        profile_id: &str,
        target_id: &str,
    ) -> Result<bool, String> {
        let port = {
            let map = self
                .instances
                .lock()
                .map_err(|_| "Fingerprint browser runtime lock poisoned".to_string())?;
            match map.get(profile_id) {
                Some(BrowserSlot::Ready(p)) => p.info.cdp_port,
                _ => None,
            }
        };
        let Some(port) = port else {
            return Ok(false);
        };
        let safe_target_id = validate_cdp_target_id(target_id)?;
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(3))
            .build()
            .map_err(|e| e.to_string())?;
        let close_url = format!("http://127.0.0.1:{port}/json/close/{safe_target_id}");
        let ok = client
            .get(&close_url)
            .send()
            .await
            .map(|r| r.status().is_success())
            .unwrap_or(false);
        Ok(ok)
    }

    pub fn open_runtime_dir(&self) -> Result<String, String> {
        let dir = self.runtime_dir();
        std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
        let path_str = dir.to_string_lossy().to_string();

        #[cfg(not(test))]
        {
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
        }

        Ok(path_str)
    }
}

/// Parses `ai.fingerprint_browser` JSON accepting both canonical `camelCase`
/// (Tauri `FingerprintBrowserConfig`) and `snake_case` keys.
pub fn parse_fingerprint_browser_config(val: &Value) -> FingerprintBrowserConfig {
    let mut cfg = FingerprintBrowserConfig::default();
    let Some(obj) = val.as_object() else {
        return cfg;
    };
    if let Some(v) = obj.get("enabled").and_then(Value::as_bool) {
        cfg.enabled = v;
    }
    if let Some(v) = obj
        .get("autoInstallOnStartup")
        .or_else(|| obj.get("auto_install_on_startup"))
        .and_then(Value::as_bool)
    {
        cfg.auto_install_on_startup = v;
    }
    if let Some(v) = obj
        .get("useWithSlipwing")
        .or_else(|| obj.get("use_with_slipwing"))
        .and_then(Value::as_bool)
    {
        cfg.use_with_slipwing = v;
    }
    if let Some(v) = obj
        .get("defaultProfileId")
        .or_else(|| obj.get("default_profile_id"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        cfg.default_profile_id = v.to_string();
    }
    if let Some(v) = obj
        .get("customExecutablePath")
        .or_else(|| obj.get("custom_executable_path"))
    {
        cfg.custom_executable_path = v
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
    }
    if let Some(v) = obj
        .get("downloadMirrorPrefix")
        .or_else(|| obj.get("download_mirror_prefix"))
    {
        cfg.download_mirror_prefix = v
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
    }
    if let Some(v) = obj
        .get("engine")
        .or_else(|| obj.get("browser_engine"))
        .and_then(Value::as_str)
    {
        match v.trim().to_ascii_lowercase().as_str() {
            "chromium" | "chrome" | "fingerprint-chromium" => {
                cfg.engine = BrowserEngineKind::Chromium;
            }
            "camoufox" => {
                cfg.engine = BrowserEngineKind::Camoufox;
            }
            _ => {}
        }
    }
    if let Some(v) = obj
        .get("idleTimeoutSecs")
        .or_else(|| obj.get("idle_timeout_secs"))
        .and_then(Value::as_u64)
    {
        cfg.idle_timeout_secs = v;
    }
    cfg
}

fn load_legacy_state_executable(
    user_data_dir: &Path,
) -> Option<(PathBuf, KernelSource, Option<String>)> {
    let legacy_path = resolve_profiles_root(user_data_dir).join("state.json");
    let raw = std::fs::read_to_string(legacy_path).ok()?;
    let val: Value = serde_json::from_str(&raw).ok()?;
    let exe_str = val
        .get("customExecutablePath")
        .or_else(|| val.get("executablePath"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())?;
    let exe_path = PathBuf::from(exe_str);
    if !exe_path.is_file() {
        return None;
    }
    let version = val
        .get("kernelVersion")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(|| Some("local".to_string()));
    Some((exe_path, KernelSource::LocalImport, version))
}

/// Resolves a pre-bundled `fingerprint-chromium` kernel shipped alongside the
/// Electron or Tauri executable.
pub fn resolve_bundled_executable() -> Option<(PathBuf, Option<String>)> {
    let exe = std::env::current_exe().ok();
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    resolve_bundled_executable_from(exe.as_deref(), Some(manifest_dir))
}

pub fn resolve_bundled_executable_from(
    current_exe: Option<&Path>,
    manifest_dir: Option<&Path>,
) -> Option<(PathBuf, Option<String>)> {
    let mut candidates = Vec::new();
    if let Some(exe_dir) = current_exe.and_then(Path::parent) {
        if let Some(parent) = exe_dir.parent() {
            // Electron packaged layout: <AppRoot>/resources/bin/flint-daemon.exe -> <AppRoot>/resources/resources/fingerprint-chromium
            candidates.push(parent.join("resources").join("fingerprint-chromium"));
            candidates.push(parent.join("fingerprint-chromium"));
        }
        // Tauri / sibling layout
        candidates.push(exe_dir.join("resources").join("fingerprint-chromium"));
        candidates.push(exe_dir.join("fingerprint-chromium"));
    }
    if let Some(dir) = manifest_dir {
        candidates.push(
            dir.join("..")
                .join("..")
                .join("..")
                .join("apps")
                .join("desktop")
                .join("resources")
                .join("fingerprint-chromium"),
        );
        candidates.push(dir.join("resources").join("fingerprint-chromium"));
    }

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

/// Locates a Chromium executable inside a file or extracted directory.
pub fn find_chromium_executable(path: &Path) -> Option<PathBuf> {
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

    let mut queue = VecDeque::new();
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
/// the current host.
///
/// Real assets are portable zips named `camoufox-<ver>-{win,lin,mac}.<arch>.zip`
/// (legacy releases) or `camoucat-<ver>-...` (newer releases after the repo
/// rename). Requires the `camoufox-`/`camoucat-` prefix and the platform
/// marker; rejects source bundles, signature/checksum sidecars, installers,
/// and non-x64 archives on Windows/Linux.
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
    // Real Linux assets are `...-lin.x86_64.zip` (never `linux-`), so accept
    // both the `lin.` marker and a legacy `linux` marker.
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

/// Detects which engine an executable path points at by its file name.
///
/// Accepts `.exe` suffixed and bare stems across host OSes so a user-supplied
/// path is classified the same way everywhere (`camoufox`/`camoucat`/`firefox`
/// → `Camoufox`; `chrome`/`chromium`/`Google Chrome` → `Chromium`).
pub fn detect_engine_from_file_name(name: &str) -> Option<BrowserEngineKind> {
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

/// Detects the engine of a user-supplied file or directory path:
/// files are classified by name, directories by the first kernel binary they
/// contain (Camoufox preferred, then Chromium). Unknown paths return `None`.
pub fn detect_engine_from_path(path: &Path) -> Option<BrowserEngineKind> {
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
pub fn find_camoufox_executable(path: &Path) -> Option<PathBuf> {
    if path.is_file() {
        return Some(path.to_path_buf());
    }
    if !path.is_dir() {
        return None;
    }

    #[cfg(target_os = "windows")]
    let target_names: &[&str] = &["camoufox.exe", "camoucat.exe", "firefox.exe"];
    #[cfg(target_os = "macos")]
    let target_names: &[&str] = &["camoufox", "camoucat", "firefox"];
    #[cfg(all(not(target_os = "windows"), not(target_os = "macos")))]
    let target_names: &[&str] = &["camoufox", "camoucat", "firefox"];

    let mut queue = VecDeque::new();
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

fn validate_release_path_segment(raw: &str, label: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed != raw
        || trimmed.len() > 128
        || trimmed == "."
        || trimmed == ".."
        || trimmed.starts_with('.')
        || trimmed.ends_with(['.', ' '])
        || trimmed.contains(['/', '\\', '\0', ':'])
        || trimmed.chars().any(char::is_control)
    {
        return Err(format!("Invalid {label}: contains unsafe path characters"));
    }
    let mut comps = Path::new(trimmed).components();
    match (comps.next(), comps.next()) {
        (Some(Component::Normal(_)), None) => Ok(trimmed.to_string()),
        _ => Err(format!("Invalid {label}: must be a single path segment")),
    }
}

fn validate_cdp_target_id(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.len() > 128
        || !trimmed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    {
        return Err("Invalid CDP targetId".to_string());
    }
    Ok(trimmed.to_string())
}

fn validate_browser_navigation_url(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.starts_with('-') {
        return Err("Invalid browser URL".to_string());
    }
    let parsed = reqwest::Url::parse(trimmed).map_err(|_| "Invalid browser URL".to_string())?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(format!(
            "Unsupported browser URL scheme '{}': only http(s) URLs are allowed",
            parsed.scheme()
        ));
    }
    Ok(parsed.to_string())
}

fn validate_preview_navigation_url(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("about:blank") {
        return Ok("about:blank".to_string());
    }
    validate_browser_navigation_url(trimmed)
}
fn validate_optional_browser_url(raw: Option<&str>) -> Result<Option<String>, String> {
    let Some(trimmed) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    validate_browser_navigation_url(trimmed).map(Some)
}

fn is_reparse_or_symlink(meta: &std::fs::Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        meta.file_type().is_symlink() || (meta.file_attributes() & 0x0400 != 0)
    }
    #[cfg(not(windows))]
    {
        meta.file_type().is_symlink()
    }
}

fn resolve_confined_uninstall_dir(runtime_root: &Path, install_dir: &Path) -> Option<PathBuf> {
    if install_dir
        .components()
        .any(|c| matches!(c, Component::ParentDir))
    {
        return None;
    }
    let meta = std::fs::symlink_metadata(install_dir).ok()?;
    if !meta.is_dir() || is_reparse_or_symlink(&meta) {
        return None;
    }
    let root_meta = std::fs::symlink_metadata(runtime_root).ok()?;
    if !root_meta.is_dir() || is_reparse_or_symlink(&root_meta) {
        return None;
    }
    let canonical_root = dunce::canonicalize(runtime_root).ok()?;
    let (mut cursor, rel) = if let Ok(r) = install_dir.strip_prefix(runtime_root) {
        (runtime_root.to_path_buf(), r)
    } else if let Ok(r) = install_dir.strip_prefix(&canonical_root) {
        (canonical_root.clone(), r)
    } else {
        return None;
    };
    let mut segment_count = 0usize;
    for comp in rel.components() {
        match comp {
            Component::Normal(part) => {
                cursor.push(part);
                let step_meta = std::fs::symlink_metadata(&cursor).ok()?;
                if is_reparse_or_symlink(&step_meta) {
                    return None;
                }
                segment_count += 1;
            }
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => return None,
        }
    }
    if segment_count == 0 {
        return None;
    }
    let canonical_target = dunce::canonicalize(install_dir).ok()?;
    if canonical_target == canonical_root || !canonical_target.starts_with(&canonical_root) {
        return None;
    }
    Some(canonical_target)
}

fn apply_mirror_prefix(url: &str, mirror_prefix: Option<&str>) -> Result<String, String> {
    let trimmed_url = url.trim();
    let parsed_asset = reqwest::Url::parse(trimmed_url)
        .map_err(|_| "Invalid release asset URL: expected an https URL".to_string())?;
    if parsed_asset.scheme() != "https" || parsed_asset.host_str().is_none() {
        return Err("Invalid release asset URL: only https URLs are allowed".to_string());
    }
    let normalized_asset = parsed_asset.to_string();
    let Some(prefix) = mirror_prefix.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(normalized_asset);
    };
    let parsed = reqwest::Url::parse(prefix)
        .map_err(|_| "Invalid downloadMirrorPrefix: expected an http(s) URL".to_string())?;
    if !matches!(parsed.scheme(), "http" | "https") || parsed.host_str().is_none() {
        return Err("Invalid downloadMirrorPrefix: only http(s) URLs are allowed".to_string());
    }
    if prefix.ends_with('/') {
        Ok(format!("{prefix}{normalized_asset}"))
    } else {
        Ok(format!("{prefix}/{normalized_asset}"))
    }
}

fn emit_progress(events: &DaemonEventBus, progress: FingerprintBrowserDownloadProgress) {
    if let Ok(payload) = serde_json::to_value(progress) {
        events.emit(FINGERPRINT_BROWSER_PROGRESS_EVENT, payload);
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

fn ensure_extract_path_confined(dest_root: &Path, target: &Path) -> Result<(), String> {
    let rel = target
        .strip_prefix(dest_root)
        .map_err(|_| "Archive entry escapes extraction root".to_string())?;
    let mut cursor = dest_root.to_path_buf();
    for comp in rel.components() {
        let Component::Normal(part) = comp else {
            return Err("Archive entry contains unsafe path component".to_string());
        };
        cursor.push(part);
        if let Ok(meta) = std::fs::symlink_metadata(&cursor) {
            if is_reparse_or_symlink(&meta) {
                return Err(format!(
                    "Archive extraction refused to traverse symlink: {}",
                    cursor.display()
                ));
            }
        }
    }
    Ok(())
}

const MAX_ARCHIVE_FILES: usize = 20_000;
const MAX_ARCHIVE_SINGLE_FILE_BYTES: u64 = 1024 * 1024 * 1024; // 1 GiB
// Camoufox/Camoucat release archives already exceed 1.25 GiB compressed (e.g.
// camoucat-159.0-beta.51-win.x86_64.zip), so a 1.5 GiB extracted cap rejects valid
// official kernels while still keeping an explicit anti-zip-bomb ceiling.
const MAX_ARCHIVE_TOTAL_BYTES: u64 = 4 * 1024 * 1024 * 1024; // 4 GiB

fn copy_bounded_archive_entry<R: Read, W: Write>(
    reader: &mut R,
    writer: &mut W,
    total_written: &mut u64,
    max_single_file_bytes: u64,
    max_total_bytes: u64,
) -> Result<u64, String> {
    let mut buf = [0u8; 64 * 1024];
    let mut file_written: u64 = 0;
    loop {
        let n = reader.read(&mut buf).map_err(|e| e.to_string())?;
        if n == 0 {
            break;
        }
        let chunk = n as u64;
        file_written = file_written
            .checked_add(chunk)
            .ok_or_else(|| "Archive file size overflow".to_string())?;
        if file_written > max_single_file_bytes {
            return Err(format!(
                "Archive entry exceeds single-file limit ({max_single_file_bytes} bytes)"
            ));
        }
        *total_written = total_written
            .checked_add(chunk)
            .ok_or_else(|| "Archive total extracted size overflow".to_string())?;
        if *total_written > max_total_bytes {
            return Err(format!(
                "Archive exceeds total extracted size limit ({max_total_bytes} bytes)"
            ));
        }
        writer.write_all(&buf[..n]).map_err(|e| e.to_string())?;
    }
    Ok(file_written)
}

fn extract_archive(archive_path: &Path, dest_dir: &Path) -> Result<(), String> {
    extract_archive_with_limits(
        archive_path,
        dest_dir,
        MAX_ARCHIVE_FILES,
        MAX_ARCHIVE_SINGLE_FILE_BYTES,
        MAX_ARCHIVE_TOTAL_BYTES,
    )
}

fn extract_archive_with_limits(
    archive_path: &Path,
    dest_dir: &Path,
    max_files: usize,
    max_single_file_bytes: u64,
    max_total_bytes: u64,
) -> Result<(), String> {
    std::fs::create_dir_all(dest_dir).map_err(|e| e.to_string())?;
    let canonical_dest = dunce::canonicalize(dest_dir).map_err(|e| e.to_string())?;
    let name_lower = archive_path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or_default()
        .to_ascii_lowercase();

    let mut file_count: usize = 0;
    let mut total_written: u64 = 0;

    if name_lower.ends_with(".zip") {
        let file = std::fs::File::open(archive_path).map_err(|e| e.to_string())?;
        let mut archive = zip::ZipArchive::new(file).map_err(|e| e.to_string())?;
        if archive.len() > max_files {
            return Err(format!("Archive exceeds maximum entry count ({max_files})"));
        }
        for idx in 0..archive.len() {
            let mut entry = archive.by_index(idx).map_err(|e| e.to_string())?;
            if entry.is_symlink()
                || entry
                    .unix_mode()
                    .is_some_and(|mode| mode & 0o170000 == 0o120000)
            {
                return Err("Archive contains disallowed symlink entry".to_string());
            }
            let Some(enclosed) = entry.enclosed_name() else {
                return Err("Archive contains unsafe path entry".to_string());
            };
            let Some(out_path) = safe_join_extract(&canonical_dest, &enclosed) else {
                return Err("Archive entry escapes extraction directory".to_string());
            };
            ensure_extract_path_confined(&canonical_dest, &out_path)?;
            if entry.is_dir() {
                std::fs::create_dir_all(&out_path).map_err(|e| e.to_string())?;
            } else {
                if let Some(parent) = out_path.parent() {
                    std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
                    ensure_extract_path_confined(&canonical_dest, parent)?;
                }
                file_count += 1;
                if file_count > max_files {
                    return Err(format!("Archive exceeds maximum file count ({max_files})"));
                }
                if entry.size() > max_single_file_bytes {
                    return Err(format!(
                        "Archive entry exceeds single-file limit ({max_single_file_bytes} bytes)"
                    ));
                }
                ensure_extract_path_confined(&canonical_dest, &out_path)?;
                let mut out_file = std::fs::File::create(&out_path).map_err(|e| e.to_string())?;
                copy_bounded_archive_entry(
                    &mut entry,
                    &mut out_file,
                    &mut total_written,
                    max_single_file_bytes,
                    max_total_bytes,
                )?;
                #[cfg(unix)]
                if let Some(mode) = entry.unix_mode() {
                    use std::os::unix::fs::PermissionsExt;
                    let safe_mode = (mode & 0o755) | 0o600;
                    let _ = std::fs::set_permissions(
                        &out_path,
                        std::fs::Permissions::from_mode(safe_mode),
                    );
                }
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
            let entry_type = entry.header().entry_type();
            if entry_type.is_symlink() || entry_type.is_hard_link() {
                return Err("Tar archive contains disallowed link entry".to_string());
            }
            if !(entry_type.is_file() || entry_type.is_dir()) {
                continue;
            }
            let rel_path = entry.path().map_err(|e| e.to_string())?.into_owned();
            let Some(out_path) = safe_join_extract(&canonical_dest, &rel_path) else {
                return Err("Tar archive entry escapes extraction directory".to_string());
            };
            ensure_extract_path_confined(&canonical_dest, &out_path)?;
            if entry_type.is_dir() {
                std::fs::create_dir_all(&out_path).map_err(|e| e.to_string())?;
            } else {
                if let Some(parent) = out_path.parent() {
                    std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
                    ensure_extract_path_confined(&canonical_dest, parent)?;
                }
                file_count += 1;
                if file_count > max_files {
                    return Err(format!(
                        "Tar archive exceeds maximum file count ({max_files})"
                    ));
                }
                if entry.header().size().unwrap_or(0) > max_single_file_bytes {
                    return Err(format!(
                        "Tar archive entry exceeds single-file limit ({max_single_file_bytes} bytes)"
                    ));
                }
                ensure_extract_path_confined(&canonical_dest, &out_path)?;
                let mut out_file = std::fs::File::create(&out_path).map_err(|e| e.to_string())?;
                copy_bounded_archive_entry(
                    &mut entry,
                    &mut out_file,
                    &mut total_written,
                    max_single_file_bytes,
                    max_total_bytes,
                )?;
                #[cfg(unix)]
                if let Ok(mode) = entry.header().mode() {
                    use std::os::unix::fs::PermissionsExt;
                    let safe_mode = (mode & 0o755) | 0o600;
                    let _ = std::fs::set_permissions(
                        &out_path,
                        std::fs::Permissions::from_mode(safe_mode),
                    );
                }
            }
        }
        return Ok(());
    }

    Err(format!(
        "Unsupported archive format for automated extraction: {}. Please extract manually and use local import.",
        archive_path.display()
    ))
}

#[cfg(windows)]
fn cdp_port_accepting(port: u16) -> bool {
    let addr = std::net::SocketAddr::from(([127, 0, 0, 1], port));
    std::net::TcpStream::connect_timeout(&addr, Duration::from_millis(120)).is_ok()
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

async fn probe_cdp_ws_endpoint(port: u16, timeout: Duration) -> Option<String> {
    ensure_rustls_crypto_provider();
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_millis(800))
        .build()
        .ok()?;
    let url = format!("http://127.0.0.1:{port}/json/version");
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Ok(resp) = client.get(&url).send().await {
            if resp.status().is_success() {
                if let Ok(json) = resp.json::<Value>().await {
                    if let Some(ws) = json
                        .get("webSocketDebuggerUrl")
                        .and_then(|v| v.as_str())
                        .filter(|s| !s.trim().is_empty())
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

/// Engine-aware readiness probe: Chromium waits for `/json/version` to expose
/// its CDP `webSocketDebuggerUrl`; Camoufox (Firefox) serves WebDriver BiDi and
/// has no such endpoint, so readiness is proven by a plain loopback TCP
/// connect on the debugging port and reported as the BiDi session URL.
async fn probe_endpoint_for_engine(
    engine: BrowserEngineKind,
    port: u16,
    timeout: Duration,
) -> Option<String> {
    match engine {
        BrowserEngineKind::Chromium => probe_cdp_ws_endpoint(port, timeout).await,
        BrowserEngineKind::Camoufox => probe_bidi_port_ready(port, timeout)
            .await
            .then(|| bidi_url_for_port(port)),
    }
}

/// TCP loopback readiness probe for the WebDriver BiDi debugging port.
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

/// After stopping a previous Camoufox instance on the same profile directory,
/// Windows may take a few hundred milliseconds to release the `parent.lock`
/// file handle. Waiting briefly avoids spurious "profile in use" startup exits.
async fn wait_for_camoufox_profile_unlock(profile_dir: &Path, timeout: Duration) {
    let lock_path = profile_dir.join("parent.lock");
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if !lock_path.exists() {
            return;
        }
        // On Windows, `remove_file` fails with sharing violation while the old
        // browser still holds `parent.lock` open and succeeds once released.
        if std::fs::remove_file(&lock_path).is_ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::FlintStorageRoots;
    use crate::remote_spark_voice::{register_remote_spark_voice_commands, RemoteSparkVoiceStore};
    use crate::DaemonRouter;
    use serde_json::json;
    use std::fs;
    use uuid::Uuid;

    fn fresh_temp_dir(label: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "flint-fp-browser-test-{label}-{}",
            Uuid::new_v4().simple()
        ));
        fs::create_dir_all(&dir).expect("create temp dir");
        dir
    }

    fn renderer_command(marker: &Path) -> std::process::Command {
        let mut cmd = process_manager::create_command(std::env::current_exe().unwrap());
        cmd.args([
            "--exact",
            "fingerprint_browser_runtime::tests::offline_renderer_child",
        ])
        .env("FLINT_TEST_RENDERER_PORT_FILE", marker)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
        cmd
    }

    #[test]
    fn offline_renderer_child() {
        let Some(marker) = std::env::var_os("FLINT_TEST_RENDERER_PORT_FILE") else {
            return;
        };
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        fs::write(marker, listener.local_addr().unwrap().port().to_string()).unwrap();
        // Bounded even on test failure. No connections are made to this listener:
        // rebinding it proves this particular process released its resource.
        std::thread::sleep(Duration::from_secs(60));
    }

    #[test]
    fn idle_recycler_child() {
        let Some(_) = std::env::var_os("FLINT_TEST_IDLE_CHILD") else {
            return;
        };
        // Bounded sleep: the sweep terminates this process via its tree guard.
        std::thread::sleep(Duration::from_secs(30));
    }

    #[test]
    fn camoufox_asset_filter_matches_host_portable_archives_only() {
        if cfg!(target_os = "windows") {
            assert!(camoufox_asset_matches("camoufox-1350.5.1-win64.zip"));
            assert!(camoufox_asset_matches("Camoufox-1350.5.1-win.x86_64.zip"));
            // Real current assets (repo renamed to daijro/camoucat).
            assert!(camoufox_asset_matches(
                "camoucat-159.0-beta.48-win.x86_64.zip"
            ));
            for bad in [
                "camoufox-1350.5.1-win64.tar.gz",
                "camoufox-1350.5.1-win64.zip.sig",
                "camoufox-1350.5.1-win32.zip",
                "camoufox-1350.5.1-win-arm64.zip",
                "camoufox-1350.5.1-linux-x86_64.zip",
                "camoufox-1350.5.1-macos.zip",
                "camoufox-1350.5.1-win64-installer.zip",
                "camoufox-source-win64.zip",
                "camoufox-1350.5.1-win64.sha256",
                "camoucat-159.0-beta.48-win.i686.zip",
                "camoucat-159.0-beta.48-lin.x86_64.zip",
                "camoucat-159.0-beta.48-mac.x86_64.zip",
                "manifest.json",
                "fingerprint-chromium-150.0-win64.zip",
            ] {
                assert!(!camoufox_asset_matches(bad), "unexpected match: {bad}");
            }
        } else if cfg!(target_os = "linux") {
            assert!(camoufox_asset_matches("camoufox-1350.5.1-linux-x86_64.zip"));
            // Regression guard: real `lin.` assets (v129 through today) must
            // match — the old `contains("linux")` rule never matched them.
            assert!(camoufox_asset_matches(
                "camoufox-158.0.1-beta.41-lin.x86_64.zip"
            ));
            assert!(camoufox_asset_matches(
                "camoucat-159.0-beta.48-lin.x86_64.zip"
            ));
            for bad in [
                "camoufox-1350.5.1-win64.zip",
                "camoufox-1350.5.1-linux-x86_64.zip.sig",
                "camoufox-1350.5.1-linux-arm64.zip",
                "camoufox-1350.5.1-linux-x86_64.tar.gz",
                "camoufox-source-linux-x86_64.zip",
                "camoucat-159.0-beta.48-lin.arm64.zip",
                "camoucat-159.0-beta.48-win.x86_64.zip",
                "camoucat-159.0-beta.48-mac.x86_64.zip",
                "manifest.json",
            ] {
                assert!(!camoufox_asset_matches(bad), "unexpected match: {bad}");
            }
        } else {
            assert!(camoufox_asset_matches("camoufox-1350.5.1-macos.zip"));
            assert!(camoufox_asset_matches(
                "camoucat-159.0-beta.48-mac.x86_64.zip"
            ));
            assert!(camoufox_asset_matches(
                "camoucat-159.0-beta.48-mac.arm64.zip"
            ));
            assert!(!camoufox_asset_matches("camoufox-1350.5.1-win64.zip"));
            assert!(!camoufox_asset_matches(
                "camoucat-159.0-beta.48-win.x86_64.zip"
            ));
            assert!(!camoufox_asset_matches(
                "camoucat-159.0-beta.48-lin.x86_64.zip"
            ));
        }
    }

    /// Kernel binary names differ per host finder: Windows uses `.exe`
    /// suffixed names, other hosts use bare stems.
    fn camoufox_kernel_file_name() -> &'static str {
        if cfg!(windows) {
            "camoufox.exe"
        } else {
            "camoufox"
        }
    }

    fn chromium_kernel_file_name() -> &'static str {
        if cfg!(windows) {
            "chrome.exe"
        } else {
            "chrome"
        }
    }

    #[test]
    fn engine_detection_classifies_kernel_paths_and_names() {
        // Direct executables (name-based detection classifies `.exe` and bare
        // stems identically on every host).
        assert_eq!(
            detect_engine_from_file_name("camoufox.exe"),
            Some(BrowserEngineKind::Camoufox)
        );
        assert_eq!(
            detect_engine_from_file_name("camoucat.exe"),
            Some(BrowserEngineKind::Camoufox)
        );
        assert_eq!(
            detect_engine_from_file_name("firefox.exe"),
            Some(BrowserEngineKind::Camoufox)
        );
        assert_eq!(
            detect_engine_from_file_name("chrome.exe"),
            Some(BrowserEngineKind::Chromium)
        );
        assert_eq!(
            detect_engine_from_file_name("Chromium"),
            Some(BrowserEngineKind::Chromium)
        );
        assert_eq!(
            detect_engine_from_file_name("Google Chrome"),
            Some(BrowserEngineKind::Chromium)
        );
        assert_eq!(detect_engine_from_file_name("notepad.exe"), None);
        assert_eq!(detect_engine_from_file_name(""), None);

        // Direct file path (host-appropriate real file).
        let camoufox_file_dir = fresh_temp_dir("engine-detect-file");
        let camoufox_file = camoufox_file_dir.join(camoufox_kernel_file_name());
        fs::write(&camoufox_file, b"x").unwrap();
        assert_eq!(
            detect_engine_from_path(&camoufox_file),
            Some(BrowserEngineKind::Camoufox)
        );
        let chromium_file_dir = fresh_temp_dir("engine-detect-chromium-file");
        let chromium_file = chromium_file_dir.join(chromium_kernel_file_name());
        fs::write(&chromium_file, b"x").unwrap();
        assert_eq!(
            detect_engine_from_path(&chromium_file),
            Some(BrowserEngineKind::Chromium)
        );

        // Directory with a nested kernel binary.
        let dir = fresh_temp_dir("engine-detect");
        fs::create_dir_all(dir.join("official").join("158.0.1-beta.41")).unwrap();
        fs::write(
            dir.join("official")
                .join("158.0.1-beta.41")
                .join(camoufox_kernel_file_name()),
            b"x",
        )
        .unwrap();
        assert_eq!(
            detect_engine_from_path(&dir),
            Some(BrowserEngineKind::Camoufox)
        );

        // Directory with only a chromium binary.
        let chromium_dir = fresh_temp_dir("engine-detect-chromium");
        fs::write(chromium_dir.join(chromium_kernel_file_name()), b"x").unwrap();
        assert_eq!(
            detect_engine_from_path(&chromium_dir),
            Some(BrowserEngineKind::Chromium)
        );

        // Empty directory / missing path.
        let empty = fresh_temp_dir("engine-detect-empty");
        assert_eq!(detect_engine_from_path(&empty), None);
        assert_eq!(detect_engine_from_path(Path::new("Z:/no/such/path")), None);

        let _ = fs::remove_dir_all(&camoufox_file_dir);
        let _ = fs::remove_dir_all(&chromium_file_dir);
        let _ = fs::remove_dir_all(&dir);
        let _ = fs::remove_dir_all(&chromium_dir);
        let _ = fs::remove_dir_all(&empty);
    }

    #[tokio::test]
    async fn update_settings_switches_engine_and_drops_conflicting_import() {
        let dir = fresh_temp_dir("engine-switch");
        let config = Arc::new(ConfigStore::new(dir.join("app.json")));
        let runtime = DaemonFingerprintBrowserRuntime::new(dir.clone(), config);
        let events = DaemonEventBus::new(4);

        // Seed a chromium custom import while chromium is configured.
        let chrome = dir.join("chrome.exe");
        fs::write(&chrome, b"exe").unwrap();
        let imported = runtime
            .import_local_executable(chrome.to_string_lossy().as_ref(), None, &events)
            .await
            .unwrap();
        assert_eq!(imported, chrome.to_string_lossy().to_string());
        let cfg = runtime.load_config().await;
        assert_eq!(cfg.engine, BrowserEngineKind::Chromium);
        assert_eq!(
            cfg.custom_executable_path.as_deref(),
            Some(chrome.to_string_lossy().as_ref())
        );

        // Switching to camoufox must drop the chromium import (it can never
        // serve as the camoufox kernel) and persist the engine target.
        runtime
            .update_settings(
                None,
                None,
                None,
                Some(BrowserEngineKind::Camoufox),
                None,
                &events,
            )
            .await
            .unwrap();
        let cfg = runtime.load_config().await;
        assert_eq!(cfg.engine, BrowserEngineKind::Camoufox);
        assert_eq!(cfg.custom_executable_path, None);

        // Idle timeout persists, including 0 (disabled).
        runtime
            .update_settings(None, None, None, None, Some(0), &events)
            .await
            .unwrap();
        let cfg = runtime.load_config().await;
        assert_eq!(cfg.idle_timeout_secs, 0);
        runtime
            .update_settings(None, None, None, None, Some(120), &events)
            .await
            .unwrap();
        let cfg = runtime.load_config().await;
        assert_eq!(cfg.idle_timeout_secs, 120);

        // Status reports configured engine + effective engine distinctly.
        let status = runtime.get_status(None).await.unwrap();
        assert_eq!(status.configured_engine, Some(BrowserEngineKind::Camoufox));

        // Switching back keeps working (no import left to conflict).
        runtime
            .update_settings(
                None,
                None,
                None,
                Some(BrowserEngineKind::Chromium),
                None,
                &events,
            )
            .await
            .unwrap();
        let cfg = runtime.load_config().await;
        assert_eq!(cfg.engine, BrowserEngineKind::Chromium);

        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn import_local_adopts_engine_matching_the_imported_kernel() {
        let dir = fresh_temp_dir("import-adopt");
        let config = Arc::new(ConfigStore::new(dir.join("app.json")));
        let runtime = DaemonFingerprintBrowserRuntime::new(dir.clone(), config);
        let events = DaemonEventBus::new(4);

        // Default config engine is camoufox; importing a directory holding a
        // chromium kernel adopts chromium instead of mislabeling the binary.
        let chromium_dir = dir.join("fingerprint-chromium");
        fs::create_dir_all(&chromium_dir).unwrap();
        fs::write(chromium_dir.join(chromium_kernel_file_name()), b"exe").unwrap();
        runtime
            .import_local_executable(chromium_dir.to_string_lossy().as_ref(), None, &events)
            .await
            .unwrap();
        let cfg = runtime.load_config().await;
        assert_eq!(cfg.engine, BrowserEngineKind::Chromium);
        assert!(cfg
            .custom_executable_path
            .as_deref()
            .is_some_and(|p| p.ends_with(chromium_kernel_file_name())));

        // Importing a camoufox kernel without an explicit engine flips back.
        let camoufox_dir = dir.join("camoufox-official");
        fs::create_dir_all(&camoufox_dir).unwrap();
        fs::write(camoufox_dir.join(camoufox_kernel_file_name()), b"exe").unwrap();
        runtime
            .import_local_executable(camoufox_dir.to_string_lossy().as_ref(), None, &events)
            .await
            .unwrap();
        let cfg = runtime.load_config().await;
        assert_eq!(cfg.engine, BrowserEngineKind::Camoufox);
        assert!(cfg
            .custom_executable_path
            .as_deref()
            .is_some_and(|p| p.ends_with(camoufox_kernel_file_name())));

        // An explicit engine that conflicts with the path is rejected.
        let err = runtime
            .import_local_executable(
                chromium_dir.to_string_lossy().as_ref(),
                Some(BrowserEngineKind::Camoufox),
                &events,
            )
            .await
            .unwrap_err();
        assert!(err.contains("chromium"), "unexpected error: {err}");

        // A path without any recognizable kernel still fails per engine.
        let empty = dir.join("empty");
        fs::create_dir_all(&empty).unwrap();
        let err = runtime
            .import_local_executable(
                empty.to_string_lossy().as_ref(),
                Some(BrowserEngineKind::Camoufox),
                &events,
            )
            .await
            .unwrap_err();
        assert!(
            err.contains("Camoufox executable"),
            "unexpected error: {err}"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn bidi_probe_detects_local_listener_and_times_out_on_closed_port() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        assert!(probe_bidi_port_ready(port, Duration::from_secs(2)).await);
        assert_eq!(
            probe_endpoint_for_engine(BrowserEngineKind::Camoufox, port, Duration::from_secs(2))
                .await,
            Some(bidi_url_for_port(port))
        );
        drop(listener);

        // Reserve the port WITHOUT listening. Dropping a listener first lets a
        // concurrent browser fixture bind the same port during either probe.
        let closed = tokio::net::TcpSocket::new_v4().unwrap();
        closed.bind(([127, 0, 0, 1], 0).into()).unwrap();
        let closed_port = closed.local_addr().unwrap().port();
        assert!(!probe_bidi_port_ready(closed_port, Duration::from_millis(300)).await);
        assert_eq!(
            probe_endpoint_for_engine(
                BrowserEngineKind::Camoufox,
                closed_port,
                Duration::from_millis(300)
            )
            .await,
            None
        );
    }

    #[test]
    fn wisp_cleanup_matches_the_exact_session_port_and_preserves_other_routes() {
        let dir = fresh_temp_dir("reap-wisp");
        let config = Arc::new(ConfigStore::new(dir.join("app.json")));
        let runtime = DaemonFingerprintBrowserRuntime::new(dir.clone(), config);
        let home = dir.join("slipwing");
        fs::create_dir_all(&home).unwrap();
        let route = crate::slipwing_runtime::web_route_file(&home);
        let pulse = home.join("wisp-live-12345");
        fs::write(&pulse, "").unwrap();
        fs::write(
            &route,
            r#"{"engine":"wisp","bidi":"ws://127.0.0.1:12345/session"}"#,
        )
        .unwrap();
        runtime.clear_wisp_route_for_port(12346);
        assert!(route.exists() && pulse.exists());
        runtime.clear_wisp_route_for_port(12345);
        assert!(!route.exists() && !pulse.exists());
        fs::write(
            &route,
            r#"{"browser":"edge","flags":["--cdp","http://127.0.0.1:12345"]}"#,
        )
        .unwrap();
        runtime.clear_wisp_route_for_port(12345);
        assert!(route.exists());
        let _ = fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn idle_recycle_sweeps_expired_instances_and_keeps_fresh_ones() {
        let dir = fresh_temp_dir("idle-recycle");
        let config = Arc::new(ConfigStore::new(dir.join("app.json")));
        let runtime = DaemonFingerprintBrowserRuntime::new(dir.clone(), config);

        let spawn_live = |profile_id: &str| {
            let mut cmd = process_manager::create_command(std::env::current_exe().unwrap());
            cmd.args([
                "--exact",
                "fingerprint_browser_runtime::tests::idle_recycler_child",
            ])
            .env("FLINT_TEST_IDLE_CHILD", "1")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
            let (root, tree) = spawn_std(&mut cmd).expect("spawn live idle child");
            runtime.insert_live_child_for_test(
                profile_id.to_string(),
                RunningBrowserInstance {
                    profile_id: profile_id.to_string(),
                    profile_name: profile_id.to_string(),
                    pid: root.id(),
                    mode: LaunchMode::Cdp,
                    headed: false,
                    cdp_port: None,
                    cdp_url: None,
                    ws_endpoint: None,
                    engine: Some(BrowserEngineKind::Camoufox),
                    bidi_url: None,
                    protocol: Some("bidi".to_string()),
                    user_data_dir: dir.to_string_lossy().into_owned(),
                    started_at: "2026-12-18T00:00:00Z".to_string(),
                },
                root,
                tree,
            );
        };

        spawn_live("stale");
        spawn_live("fresh");
        runtime.set_last_used_for_test("stale", Instant::now() - Duration::from_secs(400));

        // Timeout 0 disables idle recycling entirely.
        let listed = runtime.prune_and_list_running_with_timeout(0);
        assert_eq!(
            listed.len(),
            2,
            "idle_timeout_secs=0 must disable recycling"
        );

        // The 300s sweep recycles only the expired instance; the profile data
        // dir is never touched (logins survive on disk).
        let listed = runtime.prune_and_list_running_with_timeout(300);
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].profile_id, "fresh");
        assert!(runtime.stop_profile("fresh").unwrap());
        assert!(runtime.prune_and_list_running_with_timeout(300).is_empty());

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn parse_config_accepts_engine_and_idle_timeout_keys() {
        let cfg = parse_fingerprint_browser_config(&json!({
            "engine": "chromium",
            "idleTimeoutSecs": 0,
            "enabled": true
        }));
        assert_eq!(cfg.engine, BrowserEngineKind::Chromium);
        assert_eq!(cfg.idle_timeout_secs, 0);

        let cfg = parse_fingerprint_browser_config(&json!({"idle_timeout_secs": 30}));
        assert_eq!(cfg.engine, BrowserEngineKind::Camoufox);
        assert_eq!(cfg.idle_timeout_secs, 30);

        // Unknown engine values keep the camoufox default.
        let cfg = parse_fingerprint_browser_config(&json!({"engine": "bogus"}));
        assert_eq!(cfg.engine, BrowserEngineKind::Camoufox);
    }

    /// Camoufox launch fixture: the "kernel" is this test binary speaking the
    /// space-separated `--profile <dir>` / `--remote-debugging-port <port>`
    /// flag style produced by `build_camoufox_launch_plan`.
    async fn camoufox_launch_fixture() -> (Arc<DaemonFingerprintBrowserRuntime>, PathBuf) {
        let dir = fresh_temp_dir("camoufox-launch");
        let config = Arc::new(ConfigStore::new(dir.join("app.json")));
        let exe = std::env::current_exe().unwrap();
        config
            .set_path(
                "ai.fingerprint_browser",
                // Default engine (camoufox) + custom executable from config.
                json!({"customExecutablePath": exe}),
                &DaemonEventBus::new(4),
            )
            .await
            .unwrap();
        let mut runtime = DaemonFingerprintBrowserRuntime::new(dir, config);
        #[cfg(unix)]
        {
            runtime.inherit_fixture_port = true;
        }
        runtime.browser_command = |exe, args| {
            let flag_value = |name: &str| {
                let idx = args
                    .iter()
                    .position(|v| v == name)
                    .expect("camoufox fixture flag present");
                args[idx + 1].clone()
            };
            let mut cmd = process_manager::create_command(exe);
            cmd.args([
                "--exact",
                "fingerprint_browser_runtime::tests::offline_chromium_child",
            ])
            .arg("--nocapture")
            .env("FLINT_TEST_BROWSER_DIR", flag_value("--profile"))
            .env_remove("FLINT_TEST_BROWSER_PORT");
            // Login-mode launches omit the debugging port entirely.
            if args.iter().any(|v| v == "--remote-debugging-port") {
                cmd.env(
                    "FLINT_TEST_BROWSER_PORT",
                    flag_value("--remote-debugging-port"),
                );
            }
            cmd
        };
        let profile_dir = runtime
            .profile_store()
            .user_data_dir_for(DEFAULT_FINGERPRINT_PROFILE_ID);
        (Arc::new(runtime), profile_dir)
    }

    #[tokio::test]
    async fn camoufox_launch_reports_bidi_channel_and_reads_env() {
        let (r, dir) = camoufox_launch_fixture().await;
        let ready = r
            .launch_profile(
                Some(DEFAULT_FINGERPRINT_PROFILE_ID),
                LaunchMode::Cdp,
                false,
                None,
            )
            .await
            .unwrap_or_else(|error| {
                let details = fs::read_to_string(dir.join("fixture.stderr")).unwrap_or_default();
                panic!("camoufox CDP launch should succeed: {error}; fixture: {details}");
            });
        let port = ready.cdp_port.expect("automation instance has a port");
        assert_eq!(ready.engine, Some(BrowserEngineKind::Camoufox));
        assert_eq!(ready.protocol.as_deref(), Some("bidi"));
        assert_eq!(
            ready.bidi_url.as_deref(),
            Some(bidi_url_for_port(port).as_str())
        );
        assert!(
            ready.ws_endpoint.is_none(),
            "camoufox serves no CDP ws endpoint"
        );
        // An unrelated loopback listener must not satisfy this fixture's probe.
        let marker = dir.join(format!("spawned-{}", ready.pid));
        #[cfg(not(unix))]
        wait_for_listener(&marker).await;
        assert_eq!(fs::read_to_string(marker).unwrap(), port.to_string());

        // Slipwing env injection switches to the Wisp BiDi channel for the
        // running camoufox instance.
        let env_map: HashMap<String, String> = r.resolve_slipwing_env().await.into_iter().collect();
        assert_eq!(
            env_map.get("FLINT_WISP_ENGINE").map(String::as_str),
            Some("camoufox")
        );
        assert_eq!(
            env_map.get("FLINT_WISP_BIDI_URL").map(String::as_str),
            Some(ready.bidi_url.as_deref().unwrap())
        );
        assert_eq!(
            env_map.get("FLINT_WISP_PROFILE_ID").map(String::as_str),
            Some(DEFAULT_FINGERPRINT_PROFILE_ID)
        );
        assert!(!env_map.contains_key("AGENT_BROWSER_EXECUTABLE_PATH"));

        assert!(r.stop_profile(DEFAULT_FINGERPRINT_PROFILE_ID).unwrap());
        fs::remove_dir_all(r.user_data_dir()).unwrap();
    }

    #[test]
    fn offline_chromium_child() {
        let Some(dir) = std::env::var_os("FLINT_TEST_BROWSER_DIR").map(PathBuf::from) else {
            return;
        };
        let _renderer = renderer_command(&dir.join(format!("renderer-{}", std::process::id())))
            .spawn()
            .unwrap();
        let Ok(port) = std::env::var("FLINT_TEST_BROWSER_PORT") else {
            // Login-mode fixture: leave the renderer alive on normal browser exit.
            let deadline = Instant::now() + Duration::from_secs(60);
            while !dir.join("exit-browser").exists() && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(10));
            }
            return;
        };
        let port = port.parse::<u16>().unwrap();
        let marker = dir.join(format!("spawned-{}", std::process::id()));
        #[cfg(unix)]
        let inherited = if std::env::var_os("FLINT_TEST_INHERIT_SOCKET").is_some() {
            use std::os::fd::AsFd;
            let fd = std::io::stdin().as_fd().try_clone_to_owned().unwrap();
            let socket = tokio::net::TcpSocket::from_std_stream(std::net::TcpStream::from(fd));
            let addr = socket.local_addr().unwrap();
            assert_eq!(addr, ([127, 0, 0, 1], port).into());
            // A second binder must fail before listen, and nothing can yet
            // report BiDi readiness. Publish identity before enabling connect.
            assert_eq!(
                TcpListener::bind(addr).unwrap_err().kind(),
                io::ErrorKind::AddrInUse
            );
            assert!(
                std::net::TcpStream::connect_timeout(&addr, Duration::from_millis(200)).is_err()
            );
            fs::write(&marker, port.to_string()).unwrap();
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_io()
                .build()
                .unwrap();
            let _enter = rt.enter();
            let listener = socket.listen(128).unwrap().into_std().unwrap();
            listener.set_nonblocking(false).unwrap();
            Some(listener)
        } else {
            None
        };
        #[cfg(not(unix))]
        let inherited: Option<TcpListener> = None;
        let listener = inherited.unwrap_or_else(|| {
            let listener = TcpListener::bind(("127.0.0.1", port)).unwrap();
            fs::write(&marker, port.to_string()).unwrap();
            listener
        });
        // Hold the port without advertising a CDP endpoint until the test releases it.
        while !dir.join("release").exists() {
            std::thread::sleep(Duration::from_millis(10));
        }
        for mut stream in listener.incoming().flatten() {
            use std::io::Read;
            let mut request = [0u8; 1024];
            if stream.read(&mut request).unwrap_or(0) == 0 {
                continue;
            }
            let body = format!(r#"{{"webSocketDebuggerUrl":"ws://127.0.0.1:{port}/browser"}}"#);
            let _ = write!(
                stream,
                "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            );
        }
    }

    async fn launch_fixture() -> (Arc<DaemonFingerprintBrowserRuntime>, PathBuf) {
        let dir = fresh_temp_dir("profile-race");
        let config = Arc::new(ConfigStore::new(dir.join("app.json")));
        let exe = std::env::current_exe().unwrap();
        config
            .set_path(
                "ai.fingerprint_browser",
                // Pin the legacy chromium channel: this fixture speaks CDP args.
                json!({"customExecutablePath": exe, "engine": "chromium"}),
                &DaemonEventBus::new(4),
            )
            .await
            .unwrap();
        let mut runtime = DaemonFingerprintBrowserRuntime::new(dir, config);
        #[cfg(unix)]
        {
            runtime.inherit_fixture_port = true;
        }
        runtime.browser_command = |exe, args| {
            let flag = |name: &str| args.iter().find_map(|v| v.strip_prefix(name));
            let mut cmd = process_manager::create_command(exe);
            cmd.args([
                "--exact",
                "fingerprint_browser_runtime::tests::offline_chromium_child",
            ])
            .arg("--nocapture")
            .env("FLINT_TEST_BROWSER_DIR", flag("--user-data-dir=").unwrap())
            .env_remove("FLINT_TEST_BROWSER_PORT");
            if let Some(port) = flag("--remote-debugging-port=") {
                cmd.env("FLINT_TEST_BROWSER_PORT", port);
            }
            cmd
        };
        let profile_dir = runtime
            .profile_store()
            .user_data_dir_for(DEFAULT_FINGERPRINT_PROFILE_ID);
        (Arc::new(runtime), profile_dir)
    }

    fn launch(
        runtime: &Arc<DaemonFingerprintBrowserRuntime>,
    ) -> tokio::task::JoinHandle<LaunchResult> {
        let r = runtime.clone();
        tokio::spawn(async move {
            r.launch_profile(
                Some(DEFAULT_FINGERPRINT_PROFILE_ID),
                LaunchMode::Cdp,
                false,
                None,
            )
            .await
        })
    }

    async fn wait_for_start_and_waiter(
        r: &DaemonFingerprintBrowserRuntime,
        dir: &Path,
    ) -> RunningBrowserInstance {
        tokio::time::timeout(Duration::from_secs(8), async {
            loop {
                let instance = {
                    let slots = r.instances.lock().unwrap();
                    match slots.get(DEFAULT_FINGERPRINT_PROFILE_ID) {
                        Some(BrowserSlot::Starting {
                            attempt,
                            process: Some(p),
                        }) if attempt.result.receiver_count() >= 2
                            && p.info.cdp_port.is_some_and(|port| {
                                fs::read_to_string(dir.join(format!("spawned-{}", p.info.pid)))
                                    .ok()
                                    .and_then(|s| s.parse::<u16>().ok()) == Some(port)
                            }) =>
                        {
                            Some(p.info.clone())
                        }
                        _ => None,
                    }
                };
                if let Some(instance) = instance {
                    return instance;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            let state = {
                let slots = r.instances.lock().unwrap();
                match slots.get(DEFAULT_FINGERPRINT_PROFILE_ID) {
                    Some(BrowserSlot::Starting { attempt, process }) => format!(
                        "starting: receivers={}, pid/port={:?}",
                        attempt.result.receiver_count(),
                        process.as_ref().map(|p| (p.info.pid, p.info.cdp_port)),
                    ),
                    Some(BrowserSlot::Ready(p)) => format!("ready: pid={}", p.info.pid),
                    None => "no slot".to_string(),
                }
            };
            let markers: Vec<_> = fs::read_dir(dir)
                .into_iter()
                .flatten()
                .flatten()
                .filter(|e| e.file_name().to_string_lossy().starts_with("spawned-"))
                .map(|e| (e.file_name(), fs::read_to_string(e.path())))
                .collect();
            let stderr = fs::read_to_string(dir.join("fixture.stderr"));
            panic!("expected spawned child plus an overlapping launch; {state}; markers={markers:?}; stderr={stderr:?}");
        })
    }

    async fn wait_for_listener(marker: &Path) -> u16 {
        tokio::time::timeout(Duration::from_secs(8), async {
            loop {
                if let Some(port) = fs::read_to_string(marker).ok().and_then(|s| s.parse().ok()) {
                    assert_eq!(
                        TcpListener::bind(("127.0.0.1", port)).unwrap_err().kind(),
                        std::io::ErrorKind::AddrInUse
                    );
                    return port;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("fixture published its listening port")
    }

    async fn wait_for_release(port: u16) {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match TcpListener::bind(("127.0.0.1", port)) {
                    Ok(_) => return,
                    Err(e) => assert_eq!(e.kind(), std::io::ErrorKind::AddrInUse),
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("managed descendant survived cleanup");
    }

    #[tokio::test]
    async fn concurrent_profile_launches_share_one_ready_process() {
        let (r, dir) = launch_fixture().await;
        let a = launch(&r);
        let b = launch(&r);
        wait_for_start_and_waiter(&r, &dir).await;
        assert!(r.prune_and_list_running().is_empty());
        fs::write(dir.join("release"), b"").unwrap();
        let first = a.await.unwrap().unwrap();
        assert!(first.ws_endpoint.is_some());
        assert_eq!(b.await.unwrap().unwrap(), first);
        assert_eq!(r.prune_and_list_running(), vec![first]);
        assert_eq!(
            fs::read_dir(&dir)
                .unwrap()
                .flatten()
                .filter(|e| e.file_name().to_string_lossy().starts_with("spawned-"))
                .count(),
            1
        );
        r.stop_profile(DEFAULT_FINGERPRINT_PROFILE_ID).unwrap();
        fs::remove_dir_all(r.user_data_dir()).unwrap();
    }

    #[tokio::test]
    async fn stop_during_cdp_probe_reaps_child_and_cancels_waiters() {
        let (r, dir) = launch_fixture().await;
        let a = launch(&r);
        let b = launch(&r);
        let starting = wait_for_start_and_waiter(&r, &dir).await;
        let renderer = wait_for_listener(&dir.join(format!("renderer-{}", starting.pid))).await;
        assert!(r.stop_profile(DEFAULT_FINGERPRINT_PROFILE_ID).unwrap());
        let _released = TcpListener::bind(("127.0.0.1", starting.cdp_port.unwrap()))
            .expect("stopped child released its listener");
        wait_for_release(renderer).await;
        fs::write(dir.join("release"), b"").unwrap();
        let replacement = launch(&r);
        for task in [a, b] {
            let error = tokio::time::timeout(Duration::from_secs(2), task)
                .await
                .unwrap()
                .unwrap()
                .unwrap_err();
            assert!(
                error.contains("stopped") || error.contains("superseded"),
                "{error}"
            );
        }
        let ready = replacement.await.unwrap().unwrap();
        let renderer = wait_for_listener(&dir.join(format!("renderer-{}", ready.pid))).await;
        assert_eq!(r.prune_and_list_running(), vec![ready]);
        r.stop_all();
        wait_for_release(renderer).await;
        fs::remove_dir_all(r.user_data_dir()).unwrap();
    }

    #[tokio::test]
    async fn prune_reaps_orphan_renderer_and_shutdown_spares_unowned_browser() {
        let (runtime, dir) = launch_fixture().await;
        let root = runtime.user_data_dir().to_owned();
        let marker = root.join("unmanaged-browser");
        // Same executable, not spawned by this runtime. Neither a stale profile,
        // a matching process name, nor daemon shutdown grants us ownership.
        let mut external = tokio::process::Command::from(renderer_command(&marker))
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let external_port = wait_for_listener(&marker).await;
        let first = runtime
            .launch_profile(None, LaunchMode::Login, true, None)
            .await
            .unwrap();
        let orphan = wait_for_listener(&dir.join(format!("renderer-{}", first.pid))).await;
        fs::write(dir.join("exit-browser"), b"").unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while !runtime.prune_and_list_running().is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("browser root exited and was pruned");
        wait_for_release(orphan).await;
        assert!(!runtime.stop_profile(&first.profile_id).unwrap());

        fs::remove_file(dir.join("exit-browser")).unwrap();
        let next = runtime
            .launch_profile(None, LaunchMode::Login, true, None)
            .await
            .unwrap();
        let renderer = wait_for_listener(&dir.join(format!("renderer-{}", next.pid))).await;
        drop(runtime);
        wait_for_release(renderer).await;
        assert!(external.try_wait().unwrap().is_none());
        assert_eq!(wait_for_listener(&marker).await, external_port);
        external.kill().await.unwrap();
        fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn reads_existing_tauri_active_manifest_profiles_and_app_config() {
        let root = fresh_temp_dir("tauri-compat");
        let roots = FlintStorageRoots::from_test_root(root.clone());

        // 1. Seed a fake installed fingerprint-chromium binary + Tauri `active.json`
        let install_dir = roots
            .user_data_dir
            .join("runtimes")
            .join("fingerprint-chromium")
            .join("150.0.7871.186");
        fs::create_dir_all(&install_dir).unwrap();
        let fake_chrome = install_dir.join(if cfg!(windows) {
            "chrome.exe"
        } else {
            "chrome"
        });
        fs::write(&fake_chrome, b"fake-chromium-binary").unwrap();

        let active_manifest_path = roots
            .user_data_dir
            .join("runtimes")
            .join("fingerprint-chromium")
            .join("active.json");
        fs::write(
            &active_manifest_path,
            serde_json::to_string_pretty(&json!({
                "version": "150.0.7871.186",
                "tag": "150.0.7871.186",
                "executablePath": fake_chrome.to_string_lossy(),
                "installDir": install_dir.to_string_lossy(),
                "source": "managedRelease",
                "sourceUrl": "https://github.com/adryfish/fingerprint-chromium/releases/download/150.0.7871.186/test.zip",
                "installedAt": "2026-12-07T08:00:00Z"
            }))
            .unwrap(),
        )
        .unwrap();

        // 2. Seed Tauri `data/fingerprint-browser/profiles.json` with `agent-default` + a user profile
        let profiles_dir = roots.user_data_dir.join("fingerprint-browser");
        fs::create_dir_all(&profiles_dir).unwrap();
        fs::write(
            profiles_dir.join("profiles.json"),
            serde_json::to_string_pretty(&json!({
                "version": 1,
                "profiles": [
                    {
                        "id": "agent-default",
                        "name": "Agent 默认环境",
                        "description": "Existing Tauri default profile",
                        "seed": 778899,
                        "platform": "windows",
                        "brand": "Chrome",
                        "timezone": "Asia/Shanghai",
                        "lang": "zh-CN",
                        "acceptLang": "zh-CN,zh,en-US,en",
                        "disableSpoofing": [],
                        "createdAt": "2026-12-07T08:00:00Z",
                        "updatedAt": "2026-12-07T08:00:00Z"
                    },
                    {
                        "id": "work-account",
                        "name": "Work Account",
                        "description": "Isolated account",
                        "seed": 112233,
                        "platform": "windows",
                        "brand": "Edge",
                        "disableSpoofing": ["gpu"],
                        "createdAt": "2026-12-07T08:05:00Z",
                        "updatedAt": "2026-12-07T08:05:00Z"
                    }
                ]
            }))
            .unwrap(),
        )
        .unwrap();

        // 3. Seed Tauri `config/app.json` with `ai.fingerprint_browser`
        let config_path = root.join("config").join("app.json");
        fs::create_dir_all(config_path.parent().unwrap()).unwrap();
        fs::write(
            &config_path,
            serde_json::to_string_pretty(&json!({
                "ai": {
                    "computer_use_enabled": true,
                    "computer_use_engine": "slipwing",
                    "fingerprint_browser": {
                        "enabled": true,
                        "autoInstallOnStartup": true,
                        "useWithSlipwing": true,
                        "defaultProfileId": "agent-default",
                        "downloadMirrorPrefix": "https://mirror.example/"
                    }
                }
            }))
            .unwrap(),
        )
        .unwrap();

        // 4. Query through full DaemonRouter RPC (`fingerprint_browser_get_status`)
        let config_store = Arc::new(ConfigStore::new(config_path.clone()));
        let store = Arc::new(RemoteSparkVoiceStore::with_roots(
            roots.clone(),
            Arc::clone(&config_store),
        ));
        let mut router = DaemonRouter::new();
        register_remote_spark_voice_commands(&mut router, Arc::clone(&store));
        let events = DaemonEventBus::new(32);

        let resp = router
            .dispatch("fingerprint_browser_get_status", json!({}), events.clone())
            .await;
        assert!(
            resp.error.is_none(),
            "unexpected RPC error: {:?}",
            resp.error
        );
        let status = resp.result.unwrap();

        assert_eq!(status["installed"], true);
        assert_eq!(status["enabled"], true);
        assert_eq!(status["useWithSlipwing"], true);
        assert_eq!(status["slipwingInjected"], true);
        assert_eq!(status["kernelSource"], "managedRelease");
        assert_eq!(status["kernelVersion"], "150.0.7871.186");
        assert_eq!(
            status["executablePath"].as_str(),
            Some(fake_chrome.to_string_lossy().as_ref())
        );
        assert_eq!(status["defaultProfileId"], "agent-default");
        assert_eq!(status["downloadMirrorPrefix"], "https://mirror.example/");

        let profiles = status["profiles"].as_array().unwrap();
        assert_eq!(profiles.len(), 2);
        assert_eq!(profiles[0]["id"], "agent-default");
        assert_eq!(profiles[0]["seed"], 778899);
        assert_eq!(profiles[1]["id"], "work-account");

        // 5. Verify Slipwing env injection picks up the installed kernel & agent-default seed
        let env_pairs = store
            .fingerprint_browser_runtime()
            .resolve_slipwing_env()
            .await;
        let env_map: HashMap<String, String> = env_pairs.into_iter().collect();
        assert_eq!(
            env_map
                .get("AGENT_BROWSER_EXECUTABLE_PATH")
                .map(String::as_str),
            Some(fake_chrome.to_string_lossy().as_ref())
        );
        assert_eq!(
            env_map
                .get("AGENT_DESKTOP_SPACE_CHROME")
                .map(String::as_str),
            Some(fake_chrome.to_string_lossy().as_ref())
        );
        assert!(env_map
            .get("AGENT_BROWSER_ARGS")
            .unwrap()
            .lines()
            .any(|line| line == "--fingerprint=778899"));

        // 6. Verify settings updates persist to `config/app.json` under `ai.fingerprint_browser`
        let updated = router
            .dispatch(
                "fingerprint_browser_update_settings",
                json!({
                    "request": {
                        "useWithSlipwing": false,
                        "downloadMirrorPrefix": null
                    }
                }),
                events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(updated["useWithSlipwing"], false);
        assert_eq!(updated["slipwingInjected"], false);
        assert!(updated["downloadMirrorPrefix"].is_null());

        let persisted_app: Value =
            serde_json::from_str(&fs::read_to_string(&config_path).unwrap()).unwrap();
        assert_eq!(
            persisted_app["ai"]["fingerprint_browser"]["useWithSlipwing"],
            false
        );

        // 7. Verify `fingerprint_browser_set_default_profile` persists to `ai.fingerprint_browser`
        let switched = router
            .dispatch(
                "fingerprint_browser_set_default_profile",
                json!({ "request": { "profileId": "work-account" } }),
                events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(switched["defaultProfileId"], "work-account");

        let _ = fs::remove_dir_all(&root);
    }

    #[cfg(windows)]
    #[test]
    fn offline_relaunch_stub_child() {
        let Some(dir) = std::env::var_os("FLINT_TEST_RELAUNCH_DIR").map(PathBuf::from) else {
            return;
        };
        let port = std::env::var("FLINT_TEST_BROWSER_PORT").unwrap();
        let mut cmd = process_manager::create_command(std::env::current_exe().unwrap());
        cmd.args([
            "--exact",
            "fingerprint_browser_runtime::tests::offline_chromium_child",
        ])
        .env("FLINT_TEST_BROWSER_DIR", &dir)
        .env("FLINT_TEST_BROWSER_PORT", &port)
        .env_remove("FLINT_TEST_RELAUNCH_DIR")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
        let _handoff = cmd.spawn().unwrap();
        // Stub exits cleanly (code 0) immediately after spawning the real browser child.
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn cdp_launch_survives_windows_launcher_relaunch_handoff() {
        let dir = fresh_temp_dir("win-relaunch-handoff");
        let config = Arc::new(ConfigStore::new(dir.join("app.json")));
        let exe = std::env::current_exe().unwrap();
        config
            .set_path(
                "ai.fingerprint_browser",
                json!({"customExecutablePath": exe, "engine": "chromium"}),
                &DaemonEventBus::new(4),
            )
            .await
            .unwrap();
        let mut runtime = DaemonFingerprintBrowserRuntime::new(dir, config);
        runtime.browser_command = |exe, args| {
            let flag = |name: &str| args.iter().find_map(|v| v.strip_prefix(name));
            let mut cmd = process_manager::create_command(exe);
            cmd.args([
                "--exact",
                "fingerprint_browser_runtime::tests::offline_relaunch_stub_child",
            ])
            .env("FLINT_TEST_RELAUNCH_DIR", flag("--user-data-dir=").unwrap())
            .env(
                "FLINT_TEST_BROWSER_PORT",
                flag("--remote-debugging-port=").unwrap(),
            );
            cmd
        };
        let profile_dir = runtime
            .profile_store()
            .user_data_dir_for(DEFAULT_FINGERPRINT_PROFILE_ID);
        fs::create_dir_all(&profile_dir).unwrap();
        fs::write(profile_dir.join("release"), b"").unwrap();

        let ready = runtime
            .launch_profile(
                Some(DEFAULT_FINGERPRINT_PROFILE_ID),
                LaunchMode::Cdp,
                false,
                None,
            )
            .await
            .expect("clean Windows launcher relaunch handoff should succeed");
        let port = ready.cdp_port.unwrap();
        assert!(ready.ws_endpoint.is_some());
        assert_eq!(runtime.prune_and_list_running(), vec![ready]);

        assert!(runtime
            .stop_profile(DEFAULT_FINGERPRINT_PROFILE_ID)
            .unwrap());
        wait_for_release(port).await;
        assert!(runtime.prune_and_list_running().is_empty());
        fs::remove_dir_all(runtime.user_data_dir()).unwrap();
    }

    #[test]
    fn resolves_electron_bundled_fingerprint_chromium_path() {
        let app_root = fresh_temp_dir("electron-fp-bundled");
        let fake_exe = app_root
            .join("resources")
            .join("bin")
            .join("flint-daemon.exe");
        fs::create_dir_all(fake_exe.parent().unwrap()).unwrap();
        fs::write(&fake_exe, b"stub").unwrap();

        let fp_root = app_root
            .join("resources")
            .join("resources")
            .join("fingerprint-chromium");
        fs::create_dir_all(&fp_root).unwrap();
        let chrome_name = if cfg!(target_os = "windows") {
            "chrome.exe"
        } else if cfg!(target_os = "macos") {
            "Chromium"
        } else {
            "chrome"
        };
        let chrome_bin = fp_root.join(chrome_name);
        fs::write(&chrome_bin, b"fake-chrome").unwrap();
        fs::write(fp_root.join("version.txt"), "150.0.7871.186\n").unwrap();

        let (resolved_exe, version) = resolve_bundled_executable_from(Some(&fake_exe), None)
            .expect("should resolve bundled fingerprint-chromium from Electron layout");
        assert_eq!(resolved_exe, chrome_bin);
        assert_eq!(version.as_deref(), Some("150.0.7871.186"));

        let _ = fs::remove_dir_all(&app_root);
    }

    #[test]
    fn security_rejects_traversal_release_tags_malicious_urls_and_cdp_target_ids() {
        assert!(validate_release_path_segment("150.0.7871.186", "release tag").is_ok());
        for bad in [
            "..",
            ".",
            "../escape",
            "v1/../../evil",
            "foo\\bar",
            "C:evil",
            "tag\0x",
            ".hidden",
            "trailing.",
            "trailing ",
            " leading",
        ] {
            assert!(
                validate_release_path_segment(bad, "release tag").is_err(),
                "expected '{bad}' to be rejected"
            );
        }

        assert!(validate_cdp_target_id("ABCDEF0123456789-_").is_ok());
        for bad in [
            "",
            "../version",
            "id?foo=1",
            "id#frag",
            "id/close",
            "id with space",
        ] {
            assert!(
                validate_cdp_target_id(bad).is_err(),
                "expected CDP targetId '{bad}' to be rejected"
            );
        }

        assert!(validate_browser_navigation_url("https://example.com/path?a=1").is_ok());
        assert!(validate_browser_navigation_url("http://127.0.0.1:8080/").is_ok());
        assert_eq!(validate_preview_navigation_url("").unwrap(), "about:blank");
        assert_eq!(
            validate_preview_navigation_url("about:blank").unwrap(),
            "about:blank"
        );
        assert!(validate_preview_navigation_url("javascript:alert(1)").is_err());
        for bad in [
            "--gpu-launcher=calc.exe",
            "--load-extension=C:\\evil",
            "file:///C:/Windows/System32/calc.exe",
            "javascript:alert(1)",
            "chrome://settings",
            "data:text/html,<script>alert(1)</script>",
        ] {
            assert!(
                validate_browser_navigation_url(bad).is_err(),
                "expected URL '{bad}' to be rejected"
            );
        }

        assert!(
            apply_mirror_prefix("https://github.com/a/b.zip", Some("https://mirror.example"))
                .is_ok()
        );
        assert!(
            apply_mirror_prefix("https://github.com/a/b.zip", Some("file:///etc/passwd")).is_err()
        );
        assert!(
            apply_mirror_prefix("https://github.com/a/b.zip", Some("javascript:alert(1)")).is_err()
        );
        assert!(apply_mirror_prefix("http://insecure.example/a.zip", None).is_err());
        assert!(apply_mirror_prefix("file:///etc/passwd", None).is_err());
        assert!(apply_mirror_prefix("javascript:alert(1)", None).is_err());
        assert!(apply_mirror_prefix("https://github.com/a/b.zip", None).is_ok());
    }

    #[test]
    fn security_uninstall_dir_refuses_traversal_and_runtime_root() {
        let root = fresh_temp_dir("uninstall-confinement");
        let runtime_root = root.join("runtime");
        let outside = root.join("victim");
        let valid_install = runtime_root.join("150.0.7871.186");
        fs::create_dir_all(&valid_install).unwrap();
        fs::create_dir_all(&outside).unwrap();

        assert!(resolve_confined_uninstall_dir(&runtime_root, &valid_install).is_some());
        let traversal = runtime_root.join("..").join("victim");
        assert!(resolve_confined_uninstall_dir(&runtime_root, &traversal).is_none());
        assert!(resolve_confined_uninstall_dir(&runtime_root, &runtime_root).is_none());
        let parent_inside = runtime_root
            .join("150.0.7871.186")
            .join("..")
            .join("150.0.7871.186");
        assert!(resolve_confined_uninstall_dir(&runtime_root, &parent_inside).is_none());

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn security_extract_archive_rejects_zip_slip_and_symlink_entries() {
        use std::io::Write as _;
        let root = fresh_temp_dir("zip-slip");
        let zip_path = root.join("evil.zip");
        let dest = root.join("out");

        {
            let file = fs::File::create(&zip_path).unwrap();
            let mut writer = zip::ZipWriter::new(file);
            let opts = zip::write::SimpleFileOptions::default();
            writer.start_file("../pwned.txt", opts).unwrap();
            writer.write_all(b"escaped").unwrap();
            writer.finish().unwrap();
        }
        let err = extract_archive(&zip_path, &dest).unwrap_err();
        assert!(err.contains("unsafe") || err.contains("escapes"), "{err}");
        assert!(!root.join("pwned.txt").exists());

        let symlink_zip = root.join("symlink.zip");
        {
            let file = fs::File::create(&symlink_zip).unwrap();
            let mut writer = zip::ZipWriter::new(file);
            let opts = zip::write::SimpleFileOptions::default();
            writer
                .add_symlink("escape-link", "/etc/passwd", opts)
                .unwrap();
            writer.finish().unwrap();
        }
        let err = extract_archive(&symlink_zip, &dest).unwrap_err();
        assert!(err.contains("symlink"), "{err}");

        let bomb_zip = root.join("bomb.zip");
        {
            let file = fs::File::create(&bomb_zip).unwrap();
            let mut writer = zip::ZipWriter::new(file);
            let opts = zip::write::SimpleFileOptions::default();
            writer.start_file("big.bin", opts).unwrap();
            writer.write_all(&vec![b'A'; 4096]).unwrap();
            writer.finish().unwrap();
        }
        let err = extract_archive_with_limits(&bomb_zip, &dest, 10, 1024, 2048).unwrap_err();
        assert!(err.contains("limit"), "{err}");
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn fingerprint_browser_cancelled_install_cleans_staging_and_unlocks() {
        let root = fresh_temp_dir("cancelled-install");
        let dir = root.join(".staging-partial");
        fs::create_dir(&dir).unwrap();
        fs::write(dir.join("partial.zip"), b"partial").unwrap();
        let installing = Arc::new(AtomicBool::new(true));
        let guard = InstallGuard {
            installing: Arc::clone(&installing),
            staging: Some(dir.clone()),
        };
        drop(guard); // Cancellation skips InstallAttempt::finish.
        assert!(!dir.exists());
        assert!(!installing.load(Ordering::SeqCst));
        fs::remove_dir(root).unwrap();
    }

    #[test]
    fn fingerprint_browser_terminal_progress_follows_cleanup_and_unlock() {
        for phase in ["completed", "error"] {
            let dir = fresh_temp_dir(phase);
            fs::write(dir.join("partial.zip"), b"partial").unwrap();
            let installing = Arc::new(AtomicBool::new(true));
            let attempt = InstallAttempt {
                guard: Arc::new(InstallGuard {
                    installing: Arc::clone(&installing),
                    staging: Some(dir.clone()),
                }),
                version: None,
            };
            let outcome = if phase == "completed" {
                Ok((
                    (),
                    FingerprintBrowserDownloadProgress {
                        phase: phase.into(),
                        version: None,
                        downloaded_bytes: 1,
                        total_bytes: Some(1),
                        percent: Some(100.0),
                        message: None,
                    },
                ))
            } else {
                Err("failed".into())
            };
            let mut emitted = false;
            let result = attempt.finish(outcome, |event| {
                assert!(!installing.load(Ordering::SeqCst));
                assert!(!dir.exists());
                assert_eq!(event.phase, phase);
                emitted = true;
            });
            assert!(emitted);
            assert_eq!(result.is_ok(), phase == "completed");
        }
    }

    #[test]
    fn fingerprint_browser_archive_rejects_cumulative_size_over_limit() {
        use std::io::Write as _;
        let root = fresh_temp_dir("zip-total");
        let archive = root.join("total.zip");
        let mut writer = zip::ZipWriter::new(fs::File::create(&archive).unwrap());
        for name in ["a.bin", "b.bin"] {
            writer
                .start_file(name, zip::write::SimpleFileOptions::default())
                .unwrap();
            writer.write_all(b"123456").unwrap();
        }
        writer.finish().unwrap();
        let err = extract_archive_with_limits(&archive, &root.join("out"), 10, 8, 10).unwrap_err();
        assert!(err.contains("total extracted size limit"), "{err}");
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn default_archive_limits_accommodate_large_camoufox_bundles() {
        // Official camoucat Windows zip archives are ~1.29 GiB compressed, so the
        // extracted budget must comfortably exceed the legacy 1.5 GiB ceiling.
        assert!(MAX_ARCHIVE_TOTAL_BYTES >= 4 * 1024 * 1024 * 1024);
        assert!(MAX_ARCHIVE_SINGLE_FILE_BYTES >= 1024 * 1024 * 1024);
        assert!(MAX_ARCHIVE_TOTAL_BYTES >= MAX_ARCHIVE_SINGLE_FILE_BYTES);
    }

    #[tokio::test]
    async fn wait_for_camoufox_profile_unlock_clears_stale_lock_file() {
        let dir = fresh_temp_dir("camoufox-unlock");
        let lock_file = dir.join("parent.lock");
        fs::write(&lock_file, b"").unwrap();
        assert!(lock_file.exists());
        wait_for_camoufox_profile_unlock(&dir, Duration::from_millis(200)).await;
        assert!(!lock_file.exists());
        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn launch_profile_with_engine_rejects_uninstalled_explicit_engine() {
        let root = fresh_temp_dir("explicit-engine");
        let cfg_store = Arc::new(ConfigStore::new(root.join("app.json")));
        let runtime = DaemonFingerprintBrowserRuntime::new(root.clone(), cfg_store);
        let events = DaemonEventBus::new(16);
        // Configure camoufox as active engine (without installing chromium).
        runtime
            .update_settings(
                Some(true),
                None,
                None,
                Some(BrowserEngineKind::Camoufox),
                None,
                &events,
            )
            .await
            .unwrap();
        let err = runtime
            .launch_profile_with_engine(
                Some(DEFAULT_FINGERPRINT_PROFILE_ID),
                LaunchMode::Cdp,
                false,
                None,
                Some(BrowserEngineKind::Chromium),
            )
            .await
            .unwrap_err();
        assert!(
            err.contains("chromium") && err.contains("Omit `engine`"),
            "unexpected error: {err}"
        );
        let _ = fs::remove_dir_all(&root);
    }
}
