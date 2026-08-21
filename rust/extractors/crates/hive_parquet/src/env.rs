//! Project root discovery, dotenv, and CLI helpers.

use std::collections::BTreeMap;
use std::env;
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

/// Walk up from this crate / cwd for `pyproject.toml` (repo root). Cached after first call.
pub fn discover_repo_root() -> PathBuf {
    static ROOT: OnceLock<PathBuf> = OnceLock::new();
    ROOT.get_or_init(discover_repo_root_uncached).clone()
}

fn discover_repo_root_uncached() -> PathBuf {
    if let Ok(override_root) = env::var("QUANT_PROJECT_ROOT") {
        let p = PathBuf::from(override_root);
        return if p.is_absolute() {
            p
        } else {
            env::current_dir()
                .unwrap_or_else(|_| PathBuf::from("."))
                .join(p)
        };
    }
    // CARGO_MANIFEST_DIR for hive_parquet = .../rust/extractors/crates/hive_parquet
    let start = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    for candidate in start.ancestors() {
        if candidate.join("pyproject.toml").is_file() {
            return candidate.to_path_buf();
        }
    }
    env::current_dir().unwrap_or_else(|_| PathBuf::from("."))
}

fn load_env_file(path: &Path, override_existing: bool) {
    let Ok(text) = fs::read_to_string(path) else {
        return;
    };
    for raw in text.lines() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let line = line.strip_prefix("export ").unwrap_or(line).trim();
        let Some((key, val)) = line.split_once('=') else {
            continue;
        };
        let key = key.trim();
        if key.is_empty() {
            continue;
        }
        let mut val = val.trim().to_string();
        if val.len() >= 2 {
            let b = val.as_bytes()[0];
            if (b == b'"' || b == b'\'') && val.as_bytes()[val.len() - 1] == b {
                val = val[1..val.len() - 1].to_string();
            }
        }
        if override_existing || env::var_os(key).is_none() {
            env::set_var(key, val);
        }
    }
}

/// Load repo-root `.env` then `.env.local` (local overrides).
pub fn load_dotenv() {
    let root = discover_repo_root();
    load_env_file(&root.join(".env"), false);
    load_env_file(&root.join(".env.local"), true);
}

/// Absolute path: use as-is; otherwise resolve under project root.
pub fn resolve_project_path(spec: &str) -> PathBuf {
    let cleaned = spec.trim_start_matches("./");
    let p = PathBuf::from(cleaned);
    if p.is_absolute() {
        p
    } else {
        discover_repo_root().join(p)
    }
}

/// CPU-aware default pool size (capped to avoid disk thrash).
pub fn default_extract_workers() -> usize {
    let cpu = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    cpu.clamp(1, 8)
}

/// OB extract default: slightly higher cap (NVMe-friendly within-file parallelism).
pub fn default_ob_extract_workers() -> usize {
    let cpu = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    cpu.clamp(1, 16)
}

/// Print effective run config at CLI startup.
pub fn print_run_config(title: &str, items: &BTreeMap<&str, String>) {
    let width = items.keys().map(|k| k.len()).max().unwrap_or(8);
    println!("=== {title} ===");
    for (key, value) in items {
        println!("  {key:<width$}  {value}");
    }
    println!();
    let _ = io::stdout().flush();
}
