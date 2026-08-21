//! Request descriptor mirroring Python `domain.RequestedFile`.
//!
//! Python owns coverage / existence checks. Rust only receives concrete jobs:
//! path + optional half-open UTC slice `[slice_start_ms, slice_end_ms)`.

use std::collections::HashMap;
use std::path::PathBuf;
use std::ops::Deref;

use anyhow::{bail, Result};

use crate::time_window::TimeWindow;

/// One raw source file to extract, optionally time-sliced.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RequestedFile {
    pub path: PathBuf,
    pub need_slice: bool,
    pub slice_start_ms: Option<i64>,
    pub slice_end_ms: Option<i64>,
    pub result_hash: Option<String>,
    pub chunk_subtype: Option<String>,
    pub chunk_hash: Option<String>,
}

impl Deref for RequestedFile {
    type Target = std::path::Path;

    fn deref(&self) -> &Self::Target {
        &self.path
    }
}

impl RequestedFile {
    pub fn new(
        path: PathBuf,
        need_slice: bool,
        slice_start_ms: Option<i64>,
        slice_end_ms: Option<i64>,
    ) -> Result<Self> {
        if !need_slice && (slice_start_ms.is_some() || slice_end_ms.is_some()) {
            bail!("slice_start and slice_end must be None if need_slice is False");
        }
        if need_slice {
            // Validate half-open bounds (same rules as TimeWindow).
            TimeWindow::new(slice_start_ms, slice_end_ms)?;
        }
        Ok(Self {
            path,
            need_slice,
            slice_start_ms,
            slice_end_ms,
            result_hash: None,
            chunk_subtype: None,
            chunk_hash: None,
        })
    }

    /// Whole file, no per-row time filter.
    pub fn whole(path: PathBuf) -> Self {
        Self {
            path,
            need_slice: false,
            slice_start_ms: None,
            slice_end_ms: None,
            result_hash: None,
            chunk_subtype: None,
            chunk_hash: None,
        }
    }

    /// Half-open UTC slice `[start_ms, end_ms)`.
    pub fn sliced(path: PathBuf, start_ms: i64, end_ms: i64) -> Result<Self> {
        Self::new(path, true, Some(start_ms), Some(end_ms))
    }

    #[inline]
    pub fn time_window(&self) -> Result<TimeWindow> {
        if !self.need_slice {
            Ok(TimeWindow::default())
        } else {
            TimeWindow::new(self.slice_start_ms, self.slice_end_ms)
        }
    }
}

/// Coalesce duplicate paths: whole-file wins; otherwise bounding `[min_start, max_end)`.
///
/// Preserves first-seen path order. Callers that need exact non-contiguous gaps
/// should pass a single whole-file job or a pre-merged window.
pub fn coalesce_requested_files(files: &[RequestedFile]) -> Result<Vec<(RequestedFile, TimeWindow)>> {
    let mut order: Vec<String> = Vec::new();
    let mut whole: HashMap<String, PathBuf> = HashMap::new();
    let mut start_ms: HashMap<String, i64> = HashMap::new();
    let mut end_ms: HashMap<String, i64> = HashMap::new();
    let mut paths: HashMap<String, PathBuf> = HashMap::new();
    let mut metadata: HashMap<String, RequestedFile> = HashMap::new();

    for f in files {
        let key = f.path.to_string_lossy().into_owned();
        if !paths.contains_key(&key) {
            order.push(key.clone());
            paths.insert(key.clone(), f.path.clone());
            metadata.insert(key.clone(), f.clone());
        }
        if !f.need_slice {
            whole.insert(key, f.path.clone());
            continue;
        }
        let w = f.time_window()?;
        if let Some(s) = w.start_ms {
            start_ms
                .entry(key.clone())
                .and_modify(|cur| *cur = (*cur).min(s))
                .or_insert(s);
        }
        if let Some(e) = w.end_ms {
            end_ms
                .entry(key.clone())
                .and_modify(|cur| *cur = (*cur).max(e))
                .or_insert(e);
        }
    }

    let mut out = Vec::with_capacity(order.len());
    for key in order {
        let _path = paths.remove(&key).expect("path present");
        if whole.contains_key(&key) {
            out.push((metadata.remove(&key).expect("metadata present"), TimeWindow::default()));
            continue;
        }
        let window = TimeWindow::new(start_ms.remove(&key), end_ms.remove(&key))?;
        out.push((metadata.remove(&key).expect("metadata present"), window));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    #[test]
    fn whole_file_rejects_bounds() {
        let err = RequestedFile::new(
            PathBuf::from("a.csv.gz"),
            false,
            Some(1),
            None,
        )
        .unwrap_err();
        assert!(err.to_string().contains("need_slice"));
    }

    #[test]
    fn coalesce_whole_wins() {
        let a = Path::new("m.csv.gz");
        let files = vec![
            RequestedFile::sliced(a.to_path_buf(), 100, 200).unwrap(),
            RequestedFile::whole(a.to_path_buf()),
            RequestedFile::sliced(a.to_path_buf(), 300, 400).unwrap(),
        ];
        let jobs = coalesce_requested_files(&files).unwrap();
        assert_eq!(jobs.len(), 1);
        assert!(jobs[0].1.is_unbounded());
    }

    #[test]
    fn coalesce_bounds_span() {
        let a = Path::new("m.csv.gz");
        let files = vec![
            RequestedFile::sliced(a.to_path_buf(), 100, 200).unwrap(),
            RequestedFile::sliced(a.to_path_buf(), 300, 400).unwrap(),
        ];
        let jobs = coalesce_requested_files(&files).unwrap();
        assert_eq!(jobs.len(), 1);
        assert_eq!(jobs[0].1.start_ms, Some(100));
        assert_eq!(jobs[0].1.end_ms, Some(400));
    }
}
