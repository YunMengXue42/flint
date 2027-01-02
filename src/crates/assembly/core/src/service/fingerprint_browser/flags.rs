use std::path::Path;
use std::time::Instant;

use serde_json::Value;

use super::types::{BrowserEngineKind, FingerprintProfile, LaunchMode, DEFAULT_FINGERPRINT_BRAND};

pub const VALID_PLATFORMS: [&str; 3] = ["windows", "macos", "linux"];
pub const VALID_BRANDS: [&str; 4] = ["Chrome", "Edge", "Opera", "Vivaldi"];
pub const VALID_DISABLE_SPOOFING_ITEMS: [&str; 5] =
    ["font", "audio", "canvas", "clientrects", "gpu"];

/// Trusted Flint desktop WebView origins permitted to attach to loopback CDP
/// endpoints for live in-app Screencast preview (`BrowserPreviewPanel`).
pub const TRUSTED_CDP_ORIGINS: &str = "flint://app,http://openbitfun-ui.localhost,https://openbitfun-ui.localhost,openbitfun-ui://localhost,http://tauri.localhost,https://tauri.localhost,tauri://localhost,http://localhost:1422,http://127.0.0.1:1422,http://localhost:1423,http://127.0.0.1:1423";

pub fn host_default_platform() -> &'static str {
    if cfg!(target_os = "macos") {
        "macos"
    } else if cfg!(target_os = "linux") {
        "linux"
    } else {
        "windows"
    }
}

/// Generates a non-zero 32-bit fingerprint seed without requiring extra RNG crates.
pub fn generate_random_seed() -> u32 {
    let bytes = uuid::Uuid::new_v4().into_bytes();
    let raw = u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
    // Keep within positive signed 32-bit range so Chromium's `base::StringToInt`
    // parses the `--fingerprint=<seed>` flag cleanly across all platforms.
    let positive = raw & 0x7FFF_FFFF;
    if positive == 0 {
        100_001
    } else {
        positive
    }
}

/// Filters and deduplicates `--disable-spoofing` items against the Chrome 144+ allowlist.
pub fn sanitize_disable_spoofing(items: &[String]) -> Vec<String> {
    let mut out = Vec::new();
    for raw in items {
        let lower = raw.trim().to_ascii_lowercase();
        if VALID_DISABLE_SPOOFING_ITEMS.contains(&lower.as_str()) && !out.contains(&lower) {
            out.push(lower);
        }
    }
    out
}

fn has_control_or_newline(s: &str) -> bool {
    s.chars()
        .any(|c| c.is_control() || matches!(c, '\r' | '\n'))
}

fn non_empty_trimmed(value: Option<&str>) -> Option<&str> {
    value
        .map(str::trim)
        .filter(|s| !s.is_empty() && !has_control_or_newline(s))
}

/// Validates an optional Chromium initial navigation URL:
/// - rejects empty strings, control characters/newlines, and `-`-prefixed flag strings;
/// - allows only `http://`, `https://`, or `about:blank` (case-insensitive).
pub fn sanitize_initial_url(value: Option<&str>) -> Option<&str> {
    let url = non_empty_trimmed(value)?;
    if url.starts_with('-') {
        return None;
    }
    if url.eq_ignore_ascii_case("about:blank") {
        return Some(url);
    }
    let lower = url.to_ascii_lowercase();
    if lower.starts_with("http://") || lower.starts_with("https://") {
        let rest = if lower.starts_with("https://") {
            &url[8..]
        } else {
            &url[7..]
        };
        if !rest.is_empty() && !rest.starts_with('/') && !rest.chars().any(char::is_whitespace) {
            return Some(url);
        }
    }
    None
}

fn proxy_has_embedded_credentials(proxy: &str) -> bool {
    let after_scheme = proxy
        .split_once("://")
        .map(|(_, rest)| rest)
        .unwrap_or(proxy);
    let authority = after_scheme.split('/').next().unwrap_or(after_scheme);
    authority.contains('@')
}

/// Builds the pure `adryfish/fingerprint-chromium` fingerprint flags for a profile.
///
/// Used both for direct Chromium launches and for `AGENT_BROWSER_ARGS` injection
/// into Slipwing / `agent-browser`.
pub fn build_fingerprint_flags(profile: &FingerprintProfile) -> Vec<String> {
    build_fingerprint_flags_with_extra_disable_spoofing(profile, &[])
}

fn build_fingerprint_flags_with_extra_disable_spoofing(
    profile: &FingerprintProfile,
    extra_disable_spoofing: &[&str],
) -> Vec<String> {
    let seed = if profile.seed == 0 {
        100_001
    } else {
        profile.seed & 0x7FFF_FFFF
    };
    let mut args = vec![format!("--fingerprint={seed}")];

    if let Some(platform) = non_empty_trimmed(profile.platform.as_deref()) {
        let lower = platform.to_ascii_lowercase();
        if VALID_PLATFORMS.contains(&lower.as_str()) {
            args.push(format!("--fingerprint-platform={lower}"));
        }
    }

    if let Some(version) = non_empty_trimmed(profile.platform_version.as_deref()) {
        args.push(format!("--fingerprint-platform-version={version}"));
    }

    let brand =
        non_empty_trimmed(Some(profile.brand.as_str())).unwrap_or(DEFAULT_FINGERPRINT_BRAND);
    args.push(format!("--fingerprint-brand={brand}"));

    if let Some(brand_version) = non_empty_trimmed(profile.brand_version.as_deref()) {
        args.push(format!("--fingerprint-brand-version={brand_version}"));
    }

    if let Some(cores) = profile.hardware_concurrency.filter(|c| *c > 0 && *c <= 128) {
        args.push(format!("--fingerprint-hardware-concurrency={cores}"));
    }

    if let Some(tz) = non_empty_trimmed(profile.timezone.as_deref()) {
        args.push(format!("--timezone={tz}"));
    }

    if let Some(lang) = non_empty_trimmed(profile.lang.as_deref()) {
        args.push(format!("--lang={lang}"));
    }

    if let Some(accept_lang) = non_empty_trimmed(profile.accept_lang.as_deref()) {
        args.push(format!("--accept-lang={accept_lang}"));
    }

    let mut disabled = sanitize_disable_spoofing(&profile.disable_spoofing);
    for &extra in extra_disable_spoofing {
        let lower = extra.trim().to_ascii_lowercase();
        if VALID_DISABLE_SPOOFING_ITEMS.contains(&lower.as_str()) && !disabled.contains(&lower) {
            disabled.push(lower);
        }
    }
    if !disabled.is_empty() {
        args.push(format!("--disable-spoofing={}", disabled.join(",")));
    }

    args
}

/// Builds the full Chromium argument vector for launching a managed profile directly.
pub fn build_chromium_launch_args(
    profile: &FingerprintProfile,
    user_data_dir: &Path,
    cdp_port: Option<u16>,
    headless: bool,
    initial_url: Option<&str>,
) -> Vec<String> {
    // `adryfish/fingerprint-chromium` 150 crashes its renderer against anti-bot Canvas/WebGL
    // probes (e.g. Tencent `txCaptcha.html` / TDID ~3.5s after load):
    // - `canvas` spoofing crashes both headed and headless tabs;
    // - `gpu` spoofing additionally crashes under headless SwiftShader.
    // Disabling `canvas` (and `gpu` in headless mode) avoids the crash while preserving all
    // other fingerprint spoofing (`seed`, `platform`, `brand`, `font`, `audio`, `clientrects`).
    let extra_disable: &[&str] = if headless {
        &["gpu", "canvas"]
    } else {
        &["canvas"]
    };
    let mut args = build_fingerprint_flags_with_extra_disable_spoofing(profile, extra_disable);

    args.push(format!("--user-data-dir={}", user_data_dir.display()));
    args.push("--no-first-run".to_string());
    args.push("--no-default-browser-check".to_string());

    if let Some(proxy) = non_empty_trimmed(profile.proxy_server.as_deref()) {
        // Native Chromium `--proxy-server` rejects embedded user:pass credentials.
        if !proxy_has_embedded_credentials(proxy) {
            args.push(format!("--proxy-server={proxy}"));
        }
    }

    if let Some(port) = cdp_port {
        args.push(format!("--remote-debugging-port={port}"));
        args.push("--remote-debugging-address=127.0.0.1".to_string());
        args.push(format!("--remote-allow-origins={TRUSTED_CDP_ORIGINS}"));
    }

    if headless {
        args.push("--headless=new".to_string());
    }

    if let Some(url) = sanitize_initial_url(initial_url) {
        args.push("--".to_string());
        args.push(url.to_string());
    }

    args
}

/// Builds the Slipwing / `agent-browser` environment variables that route `clean`
/// and `space` browser runs through the managed fingerprint Chromium kernel.
pub fn build_slipwing_browser_env(
    executable_path: &Path,
    profile: &FingerprintProfile,
) -> Vec<(String, String)> {
    let exe = executable_path.to_string_lossy().to_string();
    // Slipwing's background runs always pass `--headless=new --enable-unsafe-swiftshader`.
    // Disable `gpu` and `canvas` spoofing so SwiftShader WebGL/Canvas anti-bot probes don't crash the renderer tab.
    let fp_flags = build_fingerprint_flags_with_extra_disable_spoofing(profile, &["gpu", "canvas"]);
    let mut env = vec![
        ("AGENT_BROWSER_EXECUTABLE_PATH".to_string(), exe.clone()),
        ("AGENT_DESKTOP_SPACE_CHROME".to_string(), exe),
        // `agent-browser` parses newline-separated args without splitting commas inside values
        // (crucial for `--accept-lang=zh-CN,zh` and `--disable-spoofing=font,gpu`).
        ("AGENT_BROWSER_ARGS".to_string(), fp_flags.join("\n")),
        (
            "AGENT_BROWSER_NO_VERSION_CHECK".to_string(),
            "1".to_string(),
        ),
    ];

    if let Some(proxy) = non_empty_trimmed(profile.proxy_server.as_deref()) {
        env.push(("AGENT_BROWSER_PROXY".to_string(), proxy.to_string()));
    }

    env
}

/// Loopback WebDriver BiDi session endpoint for a debugging port.
pub fn bidi_url_for_port(port: u16) -> String {
    format!("ws://127.0.0.1:{port}/session")
}

/// Builds the `CAMOU_CONFIG_*` fingerprint environment for a profile.
///
/// Camoufox accepts its spoofing configuration as JSON in numbered
/// `CAMOU_CONFIG_1..N` environment variables (2 KiB chunks per its native C++
/// engine loader). Profile fields map to Camoufox config keys:
/// `platform` → `os`, `lang` → `locale`, plus `timezone`, `fingerprint` (seed)
/// and `proxy`. Empty/invalid fields are omitted so Camoufox randomizes them.
pub fn build_camoufox_config_json(profile: &FingerprintProfile) -> String {
    use serde_json::json;

    let mut config = serde_json::Map::new();

    let seed = if profile.seed == 0 {
        100_001
    } else {
        profile.seed & 0x7FFF_FFFF
    };
    config.insert("fingerprint".to_string(), json!([seed]));

    if let Some(platform) = non_empty_trimmed(profile.platform.as_deref()) {
        let lower = platform.to_ascii_lowercase();
        if VALID_PLATFORMS.contains(&lower.as_str()) {
            config.insert("os".to_string(), json!(lower));
        }
    }

    if let Some(lang) = non_empty_trimmed(profile.lang.as_deref()) {
        config.insert("locale".to_string(), json!(lang));
    }

    if let Some(timezone) = non_empty_trimmed(profile.timezone.as_deref()) {
        config.insert("timezone".to_string(), json!(timezone));
    }

    if let Some(proxy) = non_empty_trimmed(profile.proxy_server.as_deref()) {
        config.insert("proxy".to_string(), json!(proxy));
    }

    serde_json::to_string(&Value::Object(config)).unwrap_or_default()
}

/// Splits a serialized Camoufox config into 2 KiB `CAMOU_CONFIG_1..N` chunks.
///
/// Chunking respects UTF-8 `char_boundary` so multi-byte locale values never
/// split mid-character, and a single-chunk config still uses the numbered
/// `CAMOU_CONFIG_1` name required by the engine loader.
pub fn encode_camou_config_env(config_json: &str) -> Vec<(String, String)> {
    const CAMOU_CONFIG_CHUNK_BYTES: usize = 2048;
    let bytes = config_json.as_bytes();
    if bytes.is_empty() {
        return Vec::new();
    }
    let mut chunks = Vec::new();
    let mut start = 0usize;
    while start < bytes.len() {
        let mut end = (start + CAMOU_CONFIG_CHUNK_BYTES).min(bytes.len());
        while end < bytes.len() && !config_json.is_char_boundary(end) {
            end -= 1;
        }
        chunks.push(config_json[start..end].to_string());
        start = end;
    }
    chunks
        .into_iter()
        .enumerate()
        .map(|(idx, chunk)| (format!("CAMOU_CONFIG_{}", idx + 1), chunk))
        .collect()
}

/// Native launch plan for a managed Camoufox instance: Firefox-style args plus
/// the `CAMOU_CONFIG_*` fingerprint environment variables.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CamoufoxLaunchPlan {
    pub args: Vec<String>,
    pub env: Vec<(String, String)>,
}

/// Builds the native Camoufox launch arguments and fingerprint environment.
///
/// - `--profile <user_data_dir>` keeps every login/cookie inside the isolated
///   per-profile data dir;
/// - `--remote-debugging-port <port>` exposes the WebDriver BiDi endpoint
///   (only in CDP/automation mode; headed login windows stay closed);
/// - `--headless` is passed only for headless automation runs;
/// - `--no-remote` avoids attaching to any pre-existing Firefox instance.
pub fn build_camoufox_launch_plan(
    profile: &FingerprintProfile,
    user_data_dir: &Path,
    port: Option<u16>,
    mode: LaunchMode,
    headless: bool,
) -> CamoufoxLaunchPlan {
    let mut args = vec![
        "--profile".to_string(),
        user_data_dir.to_string_lossy().to_string(),
        "--no-remote".to_string(),
        "--no-first-run".to_string(),
    ];

    // Headed login windows never expose a debugging endpoint.
    if mode == LaunchMode::Cdp {
        if let Some(port) = port {
            args.push("--remote-debugging-port".to_string());
            args.push(port.to_string());
        }
    }

    if headless {
        args.push("--headless".to_string());
    }

    let config_json = build_camoufox_config_json(profile);
    let env = encode_camou_config_env(&config_json);

    CamoufoxLaunchPlan { args, env }
}

/// Engine-aware extension of [`build_slipwing_browser_env`].
///
/// - `Chromium`: delegates to the legacy `AGENT_BROWSER_*` channel unchanged.
/// - `Camoufox`: injects the Wisp BiDi channel (`FLINT_WISP_ENGINE`,
///   `FLINT_WISP_BIDI_URL` when a managed instance's debug port is known, and
///   `FLINT_WISP_PROFILE_ID`) instead of the CDP-only `AGENT_BROWSER_*` vars.
pub fn build_slipwing_browser_env_for_engine(
    engine: BrowserEngineKind,
    executable_path: &Path,
    profile: &FingerprintProfile,
    bidi_port: Option<u16>,
) -> Vec<(String, String)> {
    match engine {
        BrowserEngineKind::Chromium => build_slipwing_browser_env(executable_path, profile),
        BrowserEngineKind::Camoufox => {
            let mut env = vec![
                ("FLINT_WISP_ENGINE".to_string(), "camoufox".to_string()),
                ("FLINT_WISP_PROFILE_ID".to_string(), profile.id.clone()),
            ];
            if let Some(port) = bidi_port {
                env.push(("FLINT_WISP_BIDI_URL".to_string(), bidi_url_for_port(port)));
            }
            env
        }
    }
}

/// Extends [`build_slipwing_browser_env_for_engine`] by forwarding the
/// configured `idle_timeout_secs` (`0` disables idle shutdown) to the matching
/// Slipwing driver environment variable:
/// - `Camoufox`: `FLINT_WISP_IDLE_TIMEOUT_MS`
/// - `Chromium`: `AGENT_BROWSER_IDLE_TIMEOUT_MS`
pub fn build_slipwing_browser_env_for_engine_with_idle(
    engine: BrowserEngineKind,
    executable_path: &Path,
    profile: &FingerprintProfile,
    bidi_port: Option<u16>,
    idle_timeout_secs: u64,
) -> Vec<(String, String)> {
    let mut env =
        build_slipwing_browser_env_for_engine(engine, executable_path, profile, bidi_port);
    let idle_ms = idle_timeout_secs.saturating_mul(1000).to_string();
    match engine {
        BrowserEngineKind::Camoufox => {
            env.push(("FLINT_WISP_IDLE_TIMEOUT_MS".to_string(), idle_ms));
        }
        BrowserEngineKind::Chromium => {
            env.push(("AGENT_BROWSER_IDLE_TIMEOUT_MS".to_string(), idle_ms));
        }
    }
    env
}

/// Deterministic idle-recycle predicate.
///
/// Recycles a running instance when `idle_timeout_secs > 0` and at least that
/// many seconds elapsed since `last_used_at`. `idle_timeout_secs == 0` disables
/// recycling entirely. Pure function of `(last_used_at, timeout, now)` so it is
/// unit-testable without sleeping or spawning browsers.
pub fn should_recycle_idle_instance(
    last_used_at: Instant,
    idle_timeout_secs: u64,
    now: Instant,
) -> bool {
    if idle_timeout_secs == 0 {
        return false;
    }
    now.checked_duration_since(last_used_at)
        .map(|elapsed| elapsed.as_secs() >= idle_timeout_secs)
        .unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::time::Duration;

    fn sample_profile() -> FingerprintProfile {
        FingerprintProfile {
            id: "agent-default".to_string(),
            name: "Agent Default".to_string(),
            description: String::new(),
            seed: 42_019,
            platform: Some("windows".to_string()),
            platform_version: Some("10.0.0".to_string()),
            brand: "Chrome".to_string(),
            brand_version: None,
            hardware_concurrency: Some(8),
            timezone: Some("Asia/Shanghai".to_string()),
            lang: Some("zh-CN".to_string()),
            accept_lang: Some("zh-CN,zh,en-US,en".to_string()),
            proxy_server: Some("http://127.0.0.1:7890".to_string()),
            disable_spoofing: vec!["GPU".to_string(), "invalid".to_string(), "gpu".to_string()],
            created_at: "2026-12-07T00:00:00Z".to_string(),
            updated_at: "2026-12-07T00:00:00Z".to_string(),
        }
    }

    #[test]
    fn builds_chrome_144_fingerprint_flags_cleanly() {
        let flags = build_fingerprint_flags(&sample_profile());
        assert!(flags.contains(&"--fingerprint=42019".to_string()));
        assert!(flags.contains(&"--fingerprint-platform=windows".to_string()));
        assert!(flags.contains(&"--fingerprint-platform-version=10.0.0".to_string()));
        assert!(flags.contains(&"--fingerprint-brand=Chrome".to_string()));
        assert!(flags.contains(&"--fingerprint-hardware-concurrency=8".to_string()));
        assert!(flags.contains(&"--timezone=Asia/Shanghai".to_string()));
        assert!(flags.contains(&"--lang=zh-CN".to_string()));
        assert!(flags.contains(&"--accept-lang=zh-CN,zh,en-US,en".to_string()));
        assert!(flags.contains(&"--disable-spoofing=gpu".to_string()));
    }

    #[test]
    fn launch_args_omit_authenticated_proxy_for_direct_chromium_but_keep_for_slipwing() {
        let mut profile = sample_profile();
        profile.proxy_server = Some("http://alice:secret@127.0.0.1:7890".to_string());

        let direct = build_chromium_launch_args(
            &profile,
            &PathBuf::from("C:/tmp/profile"),
            Some(9222),
            true,
            Some("https://example.com"),
        );
        assert!(!direct.iter().any(|arg| arg.starts_with("--proxy-server=")));
        assert!(direct.contains(&"--remote-debugging-port=9222".to_string()));
        assert!(direct
            .iter()
            .any(|arg| arg.starts_with("--remote-allow-origins=")
                && arg.contains("flint://app")
                && arg.contains("http://openbitfun-ui.localhost")
                && arg.contains("http://localhost:1423")
                && arg.contains("http://127.0.0.1:1423")));
        assert!(direct.contains(&"--headless=new".to_string()));
        assert_eq!(
            direct.last().map(String::as_str),
            Some("https://example.com")
        );

        let env = build_slipwing_browser_env(&PathBuf::from("C:/fp/chrome.exe"), &profile);
        let env_map: std::collections::HashMap<_, _> = env.into_iter().collect();
        assert_eq!(
            env_map.get("AGENT_BROWSER_PROXY").map(String::as_str),
            Some("http://alice:secret@127.0.0.1:7890")
        );
        assert_eq!(
            env_map
                .get("AGENT_DESKTOP_SPACE_CHROME")
                .map(String::as_str),
            Some("C:/fp/chrome.exe")
        );
        // Comma-containing flags remain intact when newline-delimited.
        let args = env_map.get("AGENT_BROWSER_ARGS").unwrap();
        assert!(args
            .lines()
            .any(|line| line == "--accept-lang=zh-CN,zh,en-US,en"));
    }

    #[test]
    fn launch_and_slipwing_apply_crash_guard_spoofing_disables() {
        let mut profile = sample_profile();
        profile.disable_spoofing.clear();

        let headed = build_chromium_launch_args(
            &profile,
            &PathBuf::from("C:/tmp/profile"),
            Some(9222),
            false,
            None,
        );
        assert!(headed.contains(&"--disable-spoofing=canvas".to_string()));

        let headless = build_chromium_launch_args(
            &profile,
            &PathBuf::from("C:/tmp/profile"),
            Some(9222),
            true,
            None,
        );
        assert!(headless.contains(&"--disable-spoofing=gpu,canvas".to_string()));

        let env = build_slipwing_browser_env(&PathBuf::from("C:/fp/chrome.exe"), &profile);
        let args = env
            .into_iter()
            .find(|(k, _)| k == "AGENT_BROWSER_ARGS")
            .map(|(_, v)| v)
            .unwrap();
        assert!(args
            .lines()
            .any(|line| line == "--disable-spoofing=gpu,canvas"));
    }

    #[test]
    fn random_seed_stays_positive_32bit() {
        for _ in 0..32 {
            let seed = generate_random_seed();
            assert!(seed > 0);
            assert!(seed <= i32::MAX as u32);
        }
    }

    #[test]
    fn camoufox_launch_plan_builds_native_args_and_config_env() {
        let plan = build_camoufox_launch_plan(
            &sample_profile(),
            &PathBuf::from("C:/tmp/cam-profile"),
            Some(9333),
            LaunchMode::Cdp,
            true,
        );
        assert_eq!(plan.args[0], "--profile");
        assert_eq!(plan.args[1], "C:/tmp/cam-profile");
        assert!(plan.args.contains(&"--no-remote".to_string()));
        assert!(plan.args.contains(&"--headless".to_string()));
        let port_idx = plan
            .args
            .iter()
            .position(|a| a == "--remote-debugging-port")
            .expect("remote debugging port flag present");
        assert_eq!(plan.args[port_idx + 1], "9333");

        let config: serde_json::Value =
            serde_json::from_str(&plan.env[0].1).expect("CAMOU_CONFIG_1 is valid JSON");
        assert_eq!(config["fingerprint"], serde_json::json!([42_019]));
        assert_eq!(config["os"], "windows");
        assert_eq!(config["locale"], "zh-CN");
        assert_eq!(config["timezone"], "Asia/Shanghai");
        assert_eq!(config["proxy"], "http://127.0.0.1:7890");
        assert_eq!(plan.env.len(), 1);
        assert_eq!(plan.env[0].0, "CAMOU_CONFIG_1");

        // Headed login mode: no debugging port, no --headless.
        let login = build_camoufox_launch_plan(
            &sample_profile(),
            &PathBuf::from("C:/tmp/cam-profile"),
            Some(9333),
            LaunchMode::Login,
            false,
        );
        assert!(!login.args.iter().any(|a| a == "--headless"));
        assert!(!login
            .args
            .iter()
            .any(|a| a == "--remote-debugging-port" || a == "9333"));
    }

    #[test]
    fn camoufox_config_json_omits_invalid_or_empty_profile_fields() {
        let mut profile = sample_profile();
        profile.platform = Some("Android".to_string());
        profile.lang = Some("  ".to_string());
        profile.timezone = Some("Asia/Shanghai\n--evil".to_string());
        profile.proxy_server = None;
        profile.seed = 0;
        let config: serde_json::Value =
            serde_json::from_str(&build_camoufox_config_json(&profile)).unwrap();
        assert!(config.get("os").is_none(), "invalid platform omitted");
        assert!(config.get("locale").is_none(), "blank locale omitted");
        assert!(config.get("timezone").is_none(), "newline timezone omitted");
        assert!(config.get("proxy").is_none(), "missing proxy omitted");
        // Zero seed falls back to a deterministic non-zero value.
        assert_eq!(config["fingerprint"], serde_json::json!([100_001]));
    }

    #[test]
    fn camou_config_env_chunks_at_2kib_on_char_boundaries() {
        // Build a config JSON larger than 2 KiB with multi-byte characters so a
        // naive byte split would land mid-character.
        let long_locale = "zh-CN".repeat(500);
        let mut profile = sample_profile();
        profile.lang = Some(long_locale.clone());
        let config_json = build_camoufox_config_json(&profile);
        assert!(config_json.len() > 2048);

        let env = encode_camou_config_env(&config_json);
        assert!(
            env.len() >= 2,
            "oversized config splits into CAMOU_CONFIG_1..N"
        );
        for (idx, (name, chunk)) in env.iter().enumerate() {
            assert_eq!(name.as_str(), format!("CAMOU_CONFIG_{}", idx + 1));
            assert!(chunk.len() <= 2048, "chunk {idx} exceeds 2 KiB");
            assert!(
                std::str::from_utf8(chunk.as_bytes()).is_ok(),
                "chunk split mid-char"
            );
        }
        let joined: String = env.into_iter().map(|(_, v)| v).collect();
        assert_eq!(joined, config_json, "chunks concatenate back losslessly");

        // Small config: exactly one numbered chunk.
        let small = encode_camou_config_env("{\"fingerprint\":[1]}");
        assert_eq!(
            small,
            vec![(
                "CAMOU_CONFIG_1".to_string(),
                "{\"fingerprint\":[1]}".to_string()
            )]
        );
        assert!(encode_camou_config_env("").is_empty());
    }

    #[test]
    fn slipwing_env_builds_dual_channel_for_engine_kinds() {
        let profile = sample_profile();

        // Chromium keeps the legacy AGENT_BROWSER_* channel untouched.
        let chromium = build_slipwing_browser_env_for_engine(
            BrowserEngineKind::Chromium,
            &PathBuf::from("C:/fp/chrome.exe"),
            &profile,
            Some(9333),
        );
        let chromium_map: std::collections::HashMap<_, _> = chromium.into_iter().collect();
        assert!(chromium_map.contains_key("AGENT_BROWSER_EXECUTABLE_PATH"));
        assert!(chromium_map.contains_key("AGENT_BROWSER_ARGS"));
        assert!(!chromium_map.contains_key("FLINT_WISP_ENGINE"));

        // Camoufox switches to the Wisp BiDi channel with the running port.
        let camoufox = build_slipwing_browser_env_for_engine(
            BrowserEngineKind::Camoufox,
            &PathBuf::from("C:/fp/camoufox.exe"),
            &profile,
            Some(9333),
        );
        let camoufox_map: std::collections::HashMap<_, _> = camoufox.into_iter().collect();
        assert_eq!(
            camoufox_map.get("FLINT_WISP_ENGINE").map(String::as_str),
            Some("camoufox")
        );
        assert_eq!(
            camoufox_map.get("FLINT_WISP_BIDI_URL").map(String::as_str),
            Some("ws://127.0.0.1:9333/session")
        );
        assert_eq!(
            camoufox_map
                .get("FLINT_WISP_PROFILE_ID")
                .map(String::as_str),
            Some("agent-default")
        );
        assert!(!camoufox_map.contains_key("AGENT_BROWSER_EXECUTABLE_PATH"));
        assert!(!camoufox_map.contains_key("AGENT_BROWSER_ARGS"));

        // Without a running instance the BiDi URL is omitted but the channel keys stay.
        let no_port = build_slipwing_browser_env_for_engine(
            BrowserEngineKind::Camoufox,
            &PathBuf::from("C:/fp/camoufox.exe"),
            &profile,
            None,
        );
        let no_port_map: std::collections::HashMap<_, _> = no_port.into_iter().collect();
        assert!(no_port_map.contains_key("FLINT_WISP_ENGINE"));
        assert!(no_port_map.contains_key("FLINT_WISP_PROFILE_ID"));
        assert!(!no_port_map.contains_key("FLINT_WISP_BIDI_URL"));

        // With idle forwarding, both engines receive matching millisecond env vars,
        // and 0 propagates literally to disable idle shutdown.
        let camoufox_idle: std::collections::HashMap<_, _> =
            build_slipwing_browser_env_for_engine_with_idle(
                BrowserEngineKind::Camoufox,
                &PathBuf::from("C:/fp/camoufox.exe"),
                &profile,
                Some(9333),
                300,
            )
            .into_iter()
            .collect();
        assert_eq!(
            camoufox_idle
                .get("FLINT_WISP_IDLE_TIMEOUT_MS")
                .map(String::as_str),
            Some("300000")
        );
        assert!(!camoufox_idle.contains_key("AGENT_BROWSER_IDLE_TIMEOUT_MS"));

        let camoufox_resident: std::collections::HashMap<_, _> =
            build_slipwing_browser_env_for_engine_with_idle(
                BrowserEngineKind::Camoufox,
                &PathBuf::from("C:/fp/camoufox.exe"),
                &profile,
                Some(9333),
                0,
            )
            .into_iter()
            .collect();
        assert_eq!(
            camoufox_resident
                .get("FLINT_WISP_IDLE_TIMEOUT_MS")
                .map(String::as_str),
            Some("0")
        );

        let chromium_idle: std::collections::HashMap<_, _> =
            build_slipwing_browser_env_for_engine_with_idle(
                BrowserEngineKind::Chromium,
                &PathBuf::from("C:/fp/chrome.exe"),
                &profile,
                None,
                600,
            )
            .into_iter()
            .collect();
        assert_eq!(
            chromium_idle
                .get("AGENT_BROWSER_IDLE_TIMEOUT_MS")
                .map(String::as_str),
            Some("600000")
        );
        assert!(!chromium_idle.contains_key("FLINT_WISP_IDLE_TIMEOUT_MS"));
    }

    #[test]
    fn idle_recycle_predicate_is_deterministic_and_zero_disables() {
        let started = Instant::now();
        assert!(!should_recycle_idle_instance(started, 300, started));
        assert!(!should_recycle_idle_instance(
            started,
            300,
            started + Duration::from_secs(299)
        ));
        assert!(should_recycle_idle_instance(
            started,
            300,
            started + Duration::from_secs(300)
        ));
        assert!(should_recycle_idle_instance(
            started,
            1,
            started + Duration::from_secs(1)
        ));
        // Timeout 0 disables recycling no matter how long the instance idles.
        assert!(!should_recycle_idle_instance(
            started,
            0,
            started + Duration::from_secs(86_400)
        ));
        // `now` before `last_used_at` never recycles.
        assert!(!should_recycle_idle_instance(
            started + Duration::from_secs(10),
            1,
            started
        ));
    }

    #[test]
    fn security_rejects_control_chars_and_newline_arg_injection_in_flags() {
        let mut profile = sample_profile();
        profile.lang = Some("zh-CN\n--gpu-launcher=calc.exe".to_string());
        profile.accept_lang = Some("zh-CN\r\n--load-extension=/tmp/evil".to_string());
        profile.timezone = Some("Asia/Shanghai\n--no-sandbox".to_string());
        profile.platform_version = Some("10.0.0\0--evil".to_string());
        profile.brand = "Chrome\n--disable-web-security".to_string();
        profile.brand_version = Some("150\n--evil".to_string());
        profile.proxy_server = Some("http://127.0.0.1:7890\n--evil".to_string());

        let flags = build_fingerprint_flags(&profile);
        assert!(flags
            .iter()
            .all(|f| !f.contains('\n') && !f.contains('\r') && !f.contains('\0')));
        assert!(!flags.iter().any(|f| f.contains("--gpu-launcher")));
        assert!(!flags.iter().any(|f| f.contains("--load-extension")));
        assert!(!flags.iter().any(|f| f.contains("--no-sandbox")));
        assert!(!flags.iter().any(|f| f.contains("--disable-web-security")));
        assert!(flags.contains(&"--fingerprint-brand=Chrome".to_string()));

        let env = build_slipwing_browser_env(&PathBuf::from("C:/fp/chrome.exe"), &profile);
        let env_map: std::collections::HashMap<_, _> = env.into_iter().collect();
        assert!(!env_map.contains_key("AGENT_BROWSER_PROXY"));
        let args = env_map.get("AGENT_BROWSER_ARGS").unwrap();
        assert!(!args.lines().any(|line| line.starts_with("--gpu-launcher")));
        assert!(args
            .lines()
            .any(|line| line == "--disable-spoofing=gpu,canvas"));
    }

    #[test]
    fn security_initial_url_allows_http_https_about_blank_and_blocks_flags_or_schemes() {
        let profile = sample_profile();

        // Allowed URLs get separated with `--`
        for allowed in [
            "https://example.com/a?b=1",
            "http://127.0.0.1:8080",
            "about:blank",
        ] {
            let args = build_chromium_launch_args(
                &profile,
                &PathBuf::from("C:/tmp/profile"),
                Some(9222),
                true,
                Some(allowed),
            );
            let len = args.len();
            assert_eq!(args[len - 2], "--");
            assert_eq!(args[len - 1], allowed);
            assert!(args.contains(&"--disable-spoofing=gpu,canvas".to_string()));
        }

        // Disallowed URLs (CLI flag injection, dangerous schemes, newline injection) are dropped
        for blocked in [
            "--gpu-launcher=calc.exe",
            "-flag",
            "file:///etc/passwd",
            "javascript:alert(1)",
            "chrome://settings",
            "https://example.com\n--no-sandbox",
            "https://example.com --no-sandbox",
        ] {
            let args = build_chromium_launch_args(
                &profile,
                &PathBuf::from("C:/tmp/profile"),
                Some(9222),
                false,
                Some(blocked),
            );
            assert!(
                !args.iter().any(|a| a == blocked),
                "blocked URL leaked: {blocked}"
            );
            assert!(!args.contains(&"--".to_string()));
            assert!(args
                .iter()
                .any(|a| a.starts_with("--disable-spoofing=") && a.contains("canvas")));
        }
    }
}
