//! Managed fingerprint browser kernel domain: dual engine model
//! (`camoufox` default lightweight Wisp-engine kernel + legacy
//! `adryfish/fingerprint-chromium` CDP kernel), CLI flag/launch-plan builders,
//! and local profile/manifest persistence.
//!
//! This module stays intentionally zero-dependency with respect to legacy
//! `agentic::*` internals and optional network/archive crates so it compiles
//! under `--no-default-features` and can be shared across desktop/CLI hosts.

pub mod flags;
pub mod store;
pub mod types;

pub use flags::{
    bidi_url_for_port, build_camoufox_config_json, build_camoufox_launch_plan,
    build_chromium_launch_args, build_fingerprint_flags, build_slipwing_browser_env,
    build_slipwing_browser_env_for_engine, build_slipwing_browser_env_for_engine_with_idle,
    encode_camou_config_env, generate_random_seed,
    host_default_platform, sanitize_disable_spoofing, should_recycle_idle_instance,
    CamoufoxLaunchPlan, VALID_BRANDS, VALID_DISABLE_SPOOFING_ITEMS, VALID_PLATFORMS,
};
pub use store::{
    load_active_manifest, load_active_manifest_for_engine, remove_active_manifest,
    remove_active_manifest_for_engine, resolve_effective_executable,
    resolve_effective_executable_with_bundled, resolve_engine_runtime_root,
    resolve_profile_user_data_dir, resolve_profiles_root, resolve_runtime_root,
    sanitize_profile_id, save_active_manifest, save_active_manifest_for_engine,
    FingerprintProfileStore,
};
pub use types::{
    BrowserEngineKind, FingerprintBrowserDownloadProgress, FingerprintBrowserStatus,
    FingerprintProfile, FingerprintProfileUpsert, KernelManifest, KernelSource, LaunchMode,
    RunningBrowserInstance, BROWSER_PROTOCOL_BIDI, BROWSER_PROTOCOL_CDP,
    DEFAULT_FINGERPRINT_BRAND, DEFAULT_FINGERPRINT_PROFILE_ID, DEFAULT_IDLE_TIMEOUT_SECS,
};
