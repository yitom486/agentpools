use std::sync::{Arc, Mutex};

use agentpools::{
    ActivitySink, AgentPool, CancellationToken, LeaseHandle, SessionLease, ShutdownMode,
    StreamReceiver, StreamSender, activity_sink, drain_activity, stream_channel_with_cancellation,
};
use agentpools_runtime::{RuntimeBackend, RuntimePrompt, build_pool};
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use serde_json::json;

type Pool = AgentPool<RuntimeBackend>;
type RuntimeLeaseHandle = LeaseHandle<RuntimeBackend>;
type RuntimeLease = SessionLease<RuntimeBackend>;

#[pyclass(name = "NativeAgentPool")]
struct PyAgentPool {
    pool: Mutex<Option<Pool>>,
}

#[pymethods]
impl PyAgentPool {
    #[new]
    fn new(config_json: &str) -> PyResult<Self> {
        let pool = build_pool(config_json).map_err(|error| {
            PyValueError::new_err(format!("invalid pool configuration: {error}"))
        })?;
        Ok(Self {
            pool: Mutex::new(Some(pool)),
        })
    }

    #[pyo3(signature = (agent_index=None, *, fresh=false))]
    fn request_lease(&self, agent_index: Option<u32>, fresh: bool) -> PyResult<PyLeaseRequest> {
        let pool = self.pool.lock().unwrap_or_else(|error| error.into_inner());
        let pool = pool
            .as_ref()
            .ok_or_else(|| PyRuntimeError::new_err("agent pool is closed"))?;
        let handle = if fresh {
            pool.request_fresh_lease(agent_index.map(|i| i as usize))
        } else if let Some(index) = agent_index {
            pool.request_lease_to(index as usize)
        } else {
            pool.request_lease()
        }
        .map_err(|error| PyRuntimeError::new_err(error.to_string()))?;
        Ok(PyLeaseRequest {
            cancellation: handle.cancellation_token(),
            handle: Mutex::new(Some(handle)),
        })
    }

    fn status_json(&self) -> PyResult<String> {
        let pool = self.pool.lock().unwrap_or_else(|error| error.into_inner());
        let Some(pool) = pool.as_ref() else {
            return Ok(json!({ "queued": 0, "active": 0, "closed": true }).to_string());
        };
        let status = pool.status();
        Ok(json!({
            "queued": status.queued,
            "active": status.active,
            "closed": status.closed
        })
        .to_string())
    }

    #[pyo3(signature = (drain = true, force = false))]
    fn close(&self, py: Python<'_>, drain: bool, force: bool) -> PyResult<String> {
        let pool = self
            .pool
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .take();
        Ok(py.detach(move || close_pool(pool, drain, force)))
    }
}

impl Drop for PyAgentPool {
    fn drop(&mut self) {
        let pool = self
            .pool
            .get_mut()
            .unwrap_or_else(|error| error.into_inner())
            .take();
        if let Some(mut pool) = pool {
            let _ = std::thread::Builder::new()
                .name("agentpools-python-finalize".into())
                .spawn(move || drop(pool.shutdown(ShutdownMode::Force)));
        }
    }
}

#[pyclass(name = "NativeLeaseRequest")]
struct PyLeaseRequest {
    cancellation: CancellationToken,
    handle: Mutex<Option<RuntimeLeaseHandle>>,
}

#[pymethods]
impl PyLeaseRequest {
    fn cancel(&self) {
        self.cancellation.cancel();
    }

    fn wait(&self, py: Python<'_>) -> PyResult<PySessionLease> {
        let handle = self
            .handle
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .take()
            .ok_or_else(|| PyRuntimeError::new_err("lease request can only be awaited once"))?;
        let lease = py
            .detach(move || handle.wait().map_err(|error| error.to_string()))
            .map_err(PyRuntimeError::new_err)?;
        Ok(PySessionLease::new(lease))
    }
}

#[pyclass(name = "NativeSessionLease")]
struct PySessionLease {
    agent_index: usize,
    lease: Mutex<Option<RuntimeLease>>,
    activity: Mutex<Option<ActivitySink>>,
    ask_cancellation: Mutex<Option<CancellationToken>>,
}

impl PySessionLease {
    fn new(lease: RuntimeLease) -> Self {
        Self {
            agent_index: lease.agent_index(),
            lease: Mutex::new(Some(lease)),
            activity: Mutex::new(None),
            ask_cancellation: Mutex::new(None),
        }
    }

    fn run_ask(
        &self,
        py: Python<'_>,
        mut prompt: RuntimePrompt,
        ask_token: CancellationToken,
    ) -> PyResult<String> {
        py.detach(move || {
            let mut guard = self.lease.lock().unwrap_or_else(|error| error.into_inner());
            let lease = guard
                .as_mut()
                .ok_or_else(|| "session lease is finished".to_string())?;
            let sink = activity_sink();
            prompt.activity = Some(sink.clone());
            if let Ok(mut slot) = self.activity.lock() {
                *slot = Some(sink);
            }
            if let Ok(mut slot) = self.ask_cancellation.lock() {
                *slot = Some(ask_token.clone());
            }
            let _clear_token = ClearAskCancellation(&self.ask_cancellation);
            let response = lease
                .ask_with_cancellation(prompt, ask_token)
                .map_err(|error| error.to_string())?;
            serde_json::to_string(&response).map_err(|error| error.to_string())
        })
        .map_err(PyRuntimeError::new_err)
    }
}

#[pyclass(name = "NativeEventStream")]
struct PyEventStream {
    sender: Mutex<Option<StreamSender>>,
    receiver: Arc<StreamReceiver>,
    cancellation: CancellationToken,
}

#[pymethods]
impl PyEventStream {
    fn next_event_json(&self, py: Python<'_>) -> Option<String> {
        py.detach(|| self.receiver.recv().map(|event| event.to_json_string()))
    }

    fn close(&self) {
        self.receiver.close();
        let _ = self
            .sender
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .take();
    }
}

struct ClearAskCancellation<'a>(&'a Mutex<Option<CancellationToken>>);

impl Drop for ClearAskCancellation<'_> {
    fn drop(&mut self) {
        if let Ok(mut slot) = self.0.lock() {
            *slot = None;
        }
    }
}

#[pymethods]
impl PySessionLease {
    #[getter]
    fn agent_index(&self) -> usize {
        self.agent_index
    }

    fn ask(&self, py: Python<'_>, prompt_json: &str) -> PyResult<String> {
        let prompt = parse_prompt(prompt_json)?;
        self.run_ask(py, prompt, CancellationToken::default())
    }

    fn open_stream(&self) -> PyEventStream {
        let cancellation = CancellationToken::default();
        let (sender, receiver) = stream_channel_with_cancellation(512, cancellation.clone());
        PyEventStream {
            sender: Mutex::new(Some(sender)),
            receiver: Arc::new(receiver),
            cancellation,
        }
    }

    fn ask_stream(
        &self,
        py: Python<'_>,
        prompt_json: &str,
        stream: &PyEventStream,
    ) -> PyResult<String> {
        let mut prompt = parse_prompt(prompt_json)?;
        let sender = stream
            .sender
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .take()
            .ok_or_else(|| PyRuntimeError::new_err("event stream was already consumed"))?;
        prompt.stream = Some(sender);
        self.run_ask(py, prompt, stream.cancellation.clone())
    }

    fn cancel(&self) {
        if let Ok(slot) = self.ask_cancellation.lock()
            && let Some(token) = slot.as_ref()
        {
            token.cancel();
        }
    }

    fn drain_events_json(&self) -> PyResult<String> {
        let events = self
            .activity
            .lock()
            .map_err(|_| PyRuntimeError::new_err("activity buffer unavailable"))?
            .as_ref()
            .map(drain_activity)
            .unwrap_or_default();
        let rendered: Vec<String> = events.iter().map(|event| event.to_json_string()).collect();
        Ok(format!("[{}]", rendered.join(",")))
    }

    fn reset(&self, py: Python<'_>) -> PyResult<()> {
        py.detach(move || {
            let mut guard = self.lease.lock().unwrap_or_else(|error| error.into_inner());
            let lease = guard
                .as_mut()
                .ok_or_else(|| "session lease is finished".to_string())?;
            lease.reset().map_err(|error| error.to_string())
        })
        .map_err(PyRuntimeError::new_err)
    }

    #[pyo3(signature = (reset = false))]
    fn finish(&self, py: Python<'_>, reset: bool) -> PyResult<()> {
        py.detach(move || {
            let lease = self
                .lease
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .take();
            if let Some(lease) = lease {
                if reset {
                    lease.finish_and_reset()
                } else {
                    lease.finish()
                }
                .map_err(|error| error.to_string())?;
            }
            Ok::<(), String>(())
        })
        .map_err(PyRuntimeError::new_err)
    }
}

fn close_pool(pool: Option<Pool>, drain: bool, force: bool) -> String {
    let Some(mut pool) = pool else {
        return json!({
            "closed": true,
            "closeErrors": [],
            "panickedWorkers": 0
        })
        .to_string();
    };
    let mode = if force {
        ShutdownMode::Force
    } else if drain {
        ShutdownMode::Drain
    } else {
        ShutdownMode::CancelPending
    };
    let report = pool.shutdown(mode);
    json!({
        "closed": true,
        "closeErrors": report.close_errors.iter().map(ToString::to_string).collect::<Vec<_>>(),
        "panickedWorkers": report.panicked_workers
    })
    .to_string()
}

fn parse_prompt(prompt_json: &str) -> PyResult<RuntimePrompt> {
    serde_json::from_str(prompt_json)
        .map_err(|error| PyValueError::new_err(format!("invalid agent prompt: {error}")))
}

#[pymodule]
fn _native(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<PyAgentPool>()?;
    module.add_class::<PyLeaseRequest>()?;
    module.add_class::<PySessionLease>()?;
    module.add_class::<PyEventStream>()?;
    Ok(())
}
