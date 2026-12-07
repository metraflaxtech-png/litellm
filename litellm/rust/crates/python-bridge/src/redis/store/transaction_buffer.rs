//! The shared transaction-list producer on a Python RedisCache's client.

use litellm_redis_store::transaction_buffer::{GatewayCount, RequestErrorCount, TransactionBuffer};
use pyo3::prelude::*;
use super::{kind_error, redis_async};
use crate::redis::client::PyRedisClient;

#[pyclass(frozen, name = "TransactionBuffer")]
pub(crate) struct PyTransactionBuffer(TransactionBuffer);

#[pymethods]
impl PyTransactionBuffer {
    #[new]
    fn new(client: PyRef<'_, PyRedisClient>) -> Self {
        Self(TransactionBuffer::new(client.client.clone()))
    }

    fn gateway_counts<'py>(&self, py: Python<'py>, rows: Vec<GatewayCount>) -> PyResult<Bound<'py, PyAny>> {
        let store = self.0.clone();
        redis_async(py, "async_rpush", kind_error, async move { store.gateway_counts(&rows).await })
    }
    fn request_errors<'py>(&self, py: Python<'py>, rows: Vec<RequestErrorCount>) -> PyResult<Bound<'py, PyAny>> {
        let store = self.0.clone();
        redis_async(py, "async_rpush", kind_error, async move { store.request_errors(&rows).await })
    }
    fn park<'py>(&self, py: Python<'py>, rows: Vec<String>, cap: usize) -> PyResult<Bound<'py, PyAny>> {
        let store = self.0.clone();
        redis_async(py, "async_rpush_and_trim", kind_error, async move { store.park(&rows, cap).await })
    }
}
