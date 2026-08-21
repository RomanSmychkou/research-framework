//! Hive partition paths and skip/force helpers.

use std::fs;
use std::path::{Path, PathBuf};

use walkdir::WalkDir;

use crate::env::resolve_project_path;
use crate::RequestedFile;

/// Format a scheme hive template and resolve under the project root.
pub fn hive_partition_dir(template: &str, keys: &[(&str, &str)]) -> PathBuf {
    let mut path_str = template.to_string();
    for (k, v) in keys {
        let needle = format!("{{{k}}}");
        path_str = path_str.replace(&needle, v);
    }
    resolve_project_path(&path_str)
}

pub fn source_parquet_path(partition_dir: &Path, source_stem: &str) -> PathBuf {
    partition_dir.join(format!("{source_stem}.parquet"))
}

/// Canonical destination for one requested chunk.  The source name is kept as
/// the payload file name; chunk metadata is the physical partition identity.
pub fn requested_file_parquet_path(file: &RequestedFile, source: &str) -> anyhow::Result<PathBuf> {
    let result_hash = file
        .result_hash
        .as_deref()
        .ok_or_else(|| anyhow::anyhow!("result_hash is required"))?;
    let chunk_subtype = file
        .chunk_subtype
        .as_deref()
        .ok_or_else(|| anyhow::anyhow!("chunk_subtype is required"))?;
    let chunk_hash = file
        .chunk_hash
        .as_deref()
        .ok_or_else(|| anyhow::anyhow!("chunk_hash is required"))?;
    if [result_hash, chunk_subtype, chunk_hash]
        .iter()
        .any(|v| v.is_empty() || v.contains('/') || v.contains('\\'))
    {
        anyhow::bail!("invalid chunk destination metadata");
    }
    Ok(hive_partition_dir(
        "data_storage/parquet_files/result_hash={result_hash}/chunk_subtype={chunk_subtype}/chunk_hash={chunk_hash}",
        &[
            ("result_hash", result_hash),
            ("chunk_subtype", chunk_subtype),
            ("chunk_hash", chunk_hash),
        ],
    )
    .join(format!("{source}.parquet")))
}

fn name_matches_source(name: &str, source_stem: &str) -> bool {
    if name == format!("{source_stem}.parquet") {
        return true;
    }
    if name.starts_with(&format!("{source_stem}-part-")) && name.ends_with(".parquet") {
        return true;
    }
    if name.starts_with(&format!("{source_stem}-r"))
        && name.contains("-part-")
        && name.ends_with(".parquet")
    {
        return true;
    }
    false
}

fn source_output_paths(lake_root: &Path, source_stem: &str) -> Vec<PathBuf> {
    if !lake_root.is_dir() {
        return Vec::new();
    }
    let mut found = Vec::new();
    for entry in WalkDir::new(lake_root).into_iter().filter_map(|e| e.ok()) {
        if !entry.file_type().is_file() {
            continue;
        }
        let name = entry.file_name().to_string_lossy();
        if name_matches_source(&name, source_stem) {
            found.push(entry.path().to_path_buf());
        }
    }
    found.sort();
    found
}

/// Return true if output already exists (O(1) expected paths first).
pub fn source_already_extracted(
    lake_root: &Path,
    source_stem: &str,
    expected_paths: &[PathBuf],
) -> bool {
    for path in expected_paths {
        if path.is_file() {
            return true;
        }
    }
    if !lake_root.is_dir() {
        return false;
    }
    for entry in WalkDir::new(lake_root).into_iter().filter_map(|e| e.ok()) {
        if !entry.file_type().is_file() {
            continue;
        }
        let name = entry.file_name().to_string_lossy();
        if name_matches_source(&name, source_stem) {
            return true;
        }
    }
    false
}

/// Delete previously extracted outputs for `source_stem`. Returns count removed.
pub fn remove_source_outputs(
    lake_root: &Path,
    source_stem: &str,
    expected_paths: &[PathBuf],
) -> usize {
    let mut removed = 0usize;
    let mut seen = std::collections::HashSet::new();
    for path in expected_paths {
        let resolved = path.canonicalize().unwrap_or_else(|_| path.clone());
        if !seen.insert(resolved) {
            continue;
        }
        if path.is_file() {
            let _ = fs::remove_file(path);
            removed += 1;
        }
    }
    for path in source_output_paths(lake_root, source_stem) {
        let resolved = path.canonicalize().unwrap_or_else(|_| path.clone());
        if !seen.insert(resolved) {
            continue;
        }
        if path.is_file() {
            let _ = fs::remove_file(&path);
            removed += 1;
        }
    }
    removed
}
