//! Hot-path helpers for interferon signals: field validation and dict
//! construction, avoiding `re` matching and `dataclasses.asdict` deep copies
//! on every signal. Pure-Python fallbacks with identical error messages live
//! in `interferon/signals/schema.py`.
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyDictMethods};

fn valid_type(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'.' | b'*'))
}
fn valid_reason(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

/// validate(signal_type, container, reason, ttl) -> None, or raise ValueError
/// with the same messages as `Signal.validate`.
#[pyfunction]
fn validate(signal_type: &str, container: &str, reason: Option<&str>, ttl: Option<f64>) -> PyResult<()> {
    if !valid_type(signal_type) {
        return Err(PyValueError::new_err(format!("invalid signal type: '{signal_type}'")));
    }
    if container.is_empty() {
        return Err(PyValueError::new_err("signal container is required"));
    }
    if let Some(r) = reason {
        if !valid_reason(r) {
            return Err(PyValueError::new_err(format!("invalid reason: '{r}'")));
        }
    }
    if let Some(t) = ttl {
        if t <= 0.0 {
            return Err(PyValueError::new_err("signal ttl must be positive"));
        }
    }
    Ok(())
}

/// Build the `to_dict` mapping directly. `metadata` and `container_labels`
/// are shallow-copied (was a deep copy via `asdict`); nested values are
/// shared, which matches JSON-serialization use and existing tests.
#[allow(clippy::too_many_arguments)]
#[pyfunction]
fn to_dict<'py>(
    py: Python<'py>,
    signal_type: &str,
    container: &str,
    timestamp: f64,
    priority: &str,
    reason: Option<&str>,
    metadata: &Bound<'py, PyDict>,
    ttl: Option<f64>,
    expires_at: Option<f64>,
    exit_code: Option<i64>,
    image: Option<&str>,
    docker_event_id: Option<&str>,
    project_signature: Option<&str>,
    container_labels: &Bound<'py, PyDict>,
) -> PyResult<Bound<'py, PyDict>> {
    let d = PyDict::new(py);
    d.set_item("type", signal_type)?;
    d.set_item("container", container)?;
    d.set_item("timestamp", timestamp)?;
    d.set_item("priority", priority)?;
    d.set_item("reason", reason)?;
    d.set_item("metadata", shallow_copy(py, metadata)?)?;
    d.set_item("ttl", ttl)?;
    d.set_item("expires_at", expires_at)?;
    d.set_item("exit_code", exit_code)?;
    d.set_item("image", image)?;
    d.set_item("docker_event_id", docker_event_id)?;
    d.set_item("project_signature", project_signature)?;
    d.set_item("container_labels", shallow_copy(py, container_labels)?)?;
    Ok(d)
}

fn shallow_copy<'py>(py: Python<'py>, src: &Bound<'py, PyDict>) -> PyResult<Bound<'py, PyDict>> {
    let out = PyDict::new(py);
    for (k, v) in src.iter() { out.set_item(k, v)?; }
    Ok(out)
}

#[pymodule]
fn _core(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(validate, m)?)?;
    m.add_function(wrap_pyfunction!(to_dict, m)?)?;
    Ok(())
}
