//! Native Python bindings are opt-in; default workspace builds need no Python SDK.
#[cfg(feature = "python")]
mod python {
    use meshffi::engine;
    use pyo3::{exceptions::PyRuntimeError, prelude::*, types::PyBytes};
    fn exception(e: engine::Error) -> PyErr {
        PyRuntimeError::new_err(format!("{}:{}", e.code, e.message))
    }
    #[pyfunction]
    fn version() -> u32 {
        engine::ABI_VERSION
    }
    #[pyfunction]
    fn start(
        py: Python<'_>,
        owner: u64,
        metadata: &Bound<'_, PyBytes>,
        data: &Bound<'_, PyBytes>,
    ) -> PyResult<u64> {
        let metadata = metadata.as_bytes();
        let data = data.as_bytes();
        if metadata.len() > engine::MAX_METADATA || data.len() > engine::MAX_DATA {
            return Err(exception(engine::Error::new(
                2,
                "request exceeds metadata/data limit",
            )));
        }
        // Copy contiguous bytes once rather than extracting a Python sequence element by element.
        let metadata = metadata.to_vec();
        let data = data.to_vec();
        py.allow_threads(move || engine::start(owner, &metadata, data))
            .map_err(exception)
    }
    #[pyfunction]
    fn poll<'py>(
        py: Python<'py>,
        request: u64,
        wait_ms: u32,
    ) -> PyResult<Option<(Bound<'py, PyBytes>, Bound<'py, PyBytes>)>> {
        let result = py
            .allow_threads(move || engine::poll(request, wait_ms))
            .map_err(exception)?;
        result
            .map(|r| {
                let metadata = serde_json::to_vec(&r.metadata)
                    .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
                Ok((PyBytes::new(py, &metadata), PyBytes::new(py, &r.data)))
            })
            .transpose()
    }
    #[pyfunction]
    fn cancel(py: Python<'_>, request: u64) -> PyResult<()> {
        py.allow_threads(move || engine::cancel(request))
            .map_err(exception)
    }
    #[pyfunction]
    fn release(py: Python<'_>, handle: u64) -> PyResult<()> {
        py.allow_threads(move || engine::release(handle))
            .map_err(exception)
    }
    #[pymodule]
    fn _native(m: &Bound<'_, PyModule>) -> PyResult<()> {
        m.add_function(wrap_pyfunction!(version, m)?)?;
        m.add_function(wrap_pyfunction!(start, m)?)?;
        m.add_function(wrap_pyfunction!(poll, m)?)?;
        m.add_function(wrap_pyfunction!(cancel, m)?)?;
        m.add_function(wrap_pyfunction!(release, m)?)?;
        Ok(())
    }
}
