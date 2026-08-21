//! PyO3 UDF: accept Python `RequestedFile` objects, release GIL for Rust compute.

use crate::{run_extract, ExtractStats};
use hive_parquet::{default_ob_extract_workers, RequestedFile};
use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3::types::{PyAnyMethods, PyDict, PyList, PyModule};
use std::path::PathBuf;

fn opt_datetime_to_ms(py: Python<'_>, obj: &Bound<'_, PyAny>) -> PyResult<Option<i64>> {
    if obj.is_none() {
        return Ok(None);
    }
    if let Ok(ms) = obj.extract::<i64>() {
        return Ok(Some(ms));
    }
    // Naive datetime is treated as UTC (matches 05_lazy_extract `_utc_midnight`).
    let datetime = py.import("datetime")?;
    let utc = datetime.getattr("timezone")?.getattr("utc")?;
    let aware = if obj.getattr("tzinfo")?.is_none() {
        let kwargs = PyDict::new(py);
        kwargs.set_item("tzinfo", utc)?;
        obj.call_method("replace", (), Some(&kwargs))?
    } else {
        obj.clone()
    };
    let ts: f64 = aware.call_method0("timestamp")?.extract()?;
    Ok(Some((ts * 1000.0).floor() as i64))
}

fn requested_file_from_py(py: Python<'_>, obj: &Bound<'_, PyAny>) -> PyResult<RequestedFile> {
    let path: PathBuf = obj.getattr("path")?.extract()?;
    let need_slice: bool = obj.getattr("need_slice")?.extract()?;
    let slice_start = opt_datetime_to_ms(py, &obj.getattr("slice_start")?)?;
    let slice_end = opt_datetime_to_ms(py, &obj.getattr("slice_end")?)?;
    let mut file = RequestedFile::new(path, need_slice, slice_start, slice_end)
        .map_err(|e| PyRuntimeError::new_err(e.to_string()))
        ?;
    file.result_hash = obj.getattr("result_hash")?.extract()?;
    file.chunk_subtype = obj.getattr("chunk_subtype")?.extract()?;
    file.chunk_hash = obj.getattr("chunk_hash")?.extract()?;
    Ok(file)
}

fn stats_to_dict(py: Python<'_>, s: ExtractStats) -> PyResult<PyObject> {
    let d = PyDict::new(py);
    d.set_item("rows", s.rows)?;
    d.set_item("files", s.files)?;
    d.set_item("workers_used", s.workers_used)?;
    Ok(d.into())
}

/// Extract order books for a list of Python `RequestedFile` objects.
///
/// GIL is held only while converting args; rayon/libdeflate run with GIL released.
#[pyfunction]
#[pyo3(signature = (files, *, workers=None, force=false, quiet=false))]
fn extract(
    py: Python<'_>,
    files: Bound<'_, PyAny>,
    workers: Option<usize>,
    force: bool,
    quiet: bool,
) -> PyResult<PyObject> {
    let seq = files.downcast::<PyList>().map_err(|_| {
        PyRuntimeError::new_err("files must be a list of RequestedFile")
    })?;
    let mut jobs = Vec::with_capacity(seq.len());
    for item in seq.iter() {
        jobs.push(requested_file_from_py(py, &item)?);
    }
    let workers = workers.unwrap_or_else(default_ob_extract_workers);
    let stats = py
        .allow_threads(|| run_extract(&jobs, workers, force, quiet))
        .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
    stats_to_dict(py, stats)
}

#[pymodule]
fn extract_ob(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(extract, m)?)?;
    m.add("__doc__", "Native Rust UDF: spot order-book → Hive Parquet")?;
    Ok(())
}
