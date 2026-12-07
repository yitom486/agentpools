//! Opt-in ACP backend that multiplexes independent sessions over one process.

use std::collections::HashMap;
use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use agentpools::{
    AgentBackend, AgentSession, CancellationToken, StreamEvent, WakeSignal, emit_stream,
    record_activity,
};
use agentpools_transport::{
    NotifyReceiver, NotifyTryRecvError, ProcessConfig, SharedIncoming, SharedJsonProcess,
    TransportError,
};
use serde_json::{Value, json};

use crate::{
    AcpConfig, AcpError, AcpPrompt, AcpResponse, HostRequestHandler, TurnObserver,
    negotiate_session_options, response_result,
};

/// ACP backend that shares one stdio process across all sessions opened from
/// clones of this backend. Each session still has its own ACP `sessionId`.
///
/// Use this as an explicit alternative to [`crate::AcpBackend`], which keeps
/// the existing one-process-per-worker behavior.
#[derive(Clone, Default)]
pub struct SharedAcpBackend {
    manager: Arc<SharedManager>,
}

impl SharedAcpBackend {
    pub fn new() -> Self {
        Self::default()
    }
}

impl AgentBackend for SharedAcpBackend {
    type Config = AcpConfig;
    type Request = AcpPrompt;
    type Response = AcpResponse;
    type Error = AcpError;
    type Session = SharedAcpSession;

    fn open(&self, config: &Self::Config) -> Result<Self::Session, Self::Error> {
        self.manager.open(config, None)
    }

    fn open_with_cancellation(
        &self,
        config: &Self::Config,
        cancellation: &CancellationToken,
    ) -> Result<Self::Session, Self::Error> {
        self.manager.open(config, Some(cancellation))
    }
}

#[derive(Default)]
struct SharedManager {
    state: Mutex<ManagerState>,
}

#[derive(Default)]
struct ManagerState {
    signature: Option<ProcessSignature>,
    process: Option<SharedProcess>,
    supports_close: bool,
}

#[derive(Clone, PartialEq)]
struct ProcessSignature {
    program: PathBuf,
    args: Vec<OsString>,
    env: HashMap<OsString, OsString>,
    auth_method: Option<String>,
    client_capabilities: Value,
    inherit_stderr: bool,
}

impl ProcessSignature {
    fn from_config(config: &AcpConfig) -> Self {
        Self {
            program: config.program.clone(),
            args: config.args.clone(),
            env: config.env.clone(),
            auth_method: config.auth_method.clone(),
            client_capabilities: config.client_capabilities.clone(),
            inherit_stderr: config.inherit_stderr,
        }
    }
}

pub fn shared_process_profile_mismatch(configs: &[AcpConfig]) -> Option<usize> {
    let first = configs.first()?;
    let signature = ProcessSignature::from_config(first);
    configs
        .iter()
        .position(|config| ProcessSignature::from_config(config) != signature)
}

impl SharedManager {
    fn open(
        &self,
        config: &AcpConfig,
        open_cancellation: Option<&CancellationToken>,
    ) -> Result<SharedAcpSession, AcpError> {
        validate_config(config)?;
        if open_cancellation.is_some_and(CancellationToken::is_cancelled) {
            return Err(AcpError::Cancelled);
        }
        let signature = ProcessSignature::from_config(config);
        let (process, supports_close) = {
            let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
            if let Some(existing) = &state.signature
                && existing != &signature
            {
                return Err(AcpError::InvalidConfig(
                    "shared ACP sessions must use the same process, auth, and client capability settings",
                ));
            }

            if let Some(process) = &state.process
                && process.is_alive()
            {
                (process.clone(), state.supports_close)
            } else {
                state.process = None;
                let process = SharedProcess::spawn(config)?;
                let initialized = process.call(
                    "initialize",
                    json!({
                        "protocolVersion": 1,
                        "clientInfo": {
                            "name": "agentpools-acp",
                            "version": env!("CARGO_PKG_VERSION")
                        },
                        "clientCapabilities": config.client_capabilities
                    }),
                    config.handshake_timeout,
                    "initialize",
                    None,
                    None,
                    None,
                    open_cancellation,
                    None,
                    &mut |_| {},
                )?;
                let version = initialized.get("protocolVersion").and_then(Value::as_u64);
                if version != Some(1) {
                    return Err(AcpError::Protocol(format!(
                        "unsupported ACP version: {version:?}"
                    )));
                }
                let supports_close = initialized
                    .pointer("/agentCapabilities/sessionCapabilities/close")
                    .or_else(|| initialized.pointer("/agentCapabilities/session/close"))
                    .is_some_and(|value| !value.is_null() && value != false);
                if let Some(method) = &config.auth_method {
                    process.call(
                        "authenticate",
                        json!({ "methodId": method }),
                        config.handshake_timeout,
                        "authenticate",
                        None,
                        None,
                        None,
                        open_cancellation,
                        None,
                        &mut |_| {},
                    )?;
                }
                state.signature = Some(signature);
                state.supports_close = supports_close;
                state.process = Some(process.clone());
                (process, supports_close)
            }
        };

        let mut session_new_params = json!({
            "cwd": config.cwd.to_string_lossy(),
            "mcpServers": config.mcp_servers
        });
        if config.ephemeral {
            session_new_params["ephemeral"] = json!(true);
        }

        let created = process.call(
            "session/new",
            session_new_params,
            config.handshake_timeout,
            "session/new",
            None,
            None,
            None,
            open_cancellation,
            None,
            &mut |_| {},
        )?;
        let session_id = created
            .get("sessionId")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| AcpError::Protocol("session/new omitted sessionId".into()))?
            .to_string();
        let signal = WakeSignal::default();
        let events = process.register_session(&session_id, Some(signal.clone()))?;
        let mut session = SharedAcpSession {
            process,
            session_id,
            events,
            signal,
            supports_close,
            ephemeral: config.ephemeral,
            handler: crate::permission_handler(config),
            prompt_timeout: config.prompt_timeout,
            close_timeout: config.close_timeout,
            selected_model: None,
            selected_effort: None,
            closed: false,
        };

        let target_session_id = session.session_id.clone();
        let handshake_timeout = config.handshake_timeout;
        let negotiated = negotiate_session_options(config, &created, &mut |config_id, value| {
            session.call(
                "session/set_config_option",
                json!({
                    "sessionId": target_session_id,
                    "configId": config_id,
                    "value": value
                }),
                handshake_timeout,
                "set config option",
                None,
                open_cancellation,
                &mut |_| {},
            )
        });
        let (selected_model, selected_effort) = match negotiated {
            Ok(values) => values,
            Err(error) => {
                let _ = session.close();
                return Err(error);
            }
        };
        session.selected_model = selected_model;
        session.selected_effort = selected_effort;
        Ok(session)
    }
}

/// One session on a shared ACP process. Closing it only closes its ACP session;
/// the shared process stays alive for the pool's other workers.
pub struct SharedAcpSession {
    process: SharedProcess,
    session_id: String,
    events: NotifyReceiver<SharedIncoming>,
    signal: WakeSignal,
    supports_close: bool,
    ephemeral: bool,
    handler: Option<Arc<dyn HostRequestHandler>>,
    prompt_timeout: Duration,
    close_timeout: Duration,
    selected_model: Option<String>,
    selected_effort: Option<String>,
    closed: bool,
}

impl SharedAcpSession {
    pub fn session_id(&self) -> &str {
        &self.session_id
    }

    /// Operating system process ID shared by this backend's sessions.
    pub fn process_id(&self) -> u32 {
        self.process.process_id()
    }

    pub fn selected_model(&self) -> Option<&str> {
        self.selected_model.as_deref()
    }

    pub fn selected_effort(&self) -> Option<&str> {
        self.selected_effort.as_deref()
    }

    #[allow(clippy::too_many_arguments)]
    fn call(
        &mut self,
        method: &'static str,
        params: Value,
        timeout: Duration,
        stage: &'static str,
        cancellation: Option<&CancellationToken>,
        open_cancellation: Option<&CancellationToken>,
        on_message: &mut dyn FnMut(&Value),
    ) -> Result<Value, AcpError> {
        self.process.call(
            method,
            params,
            timeout,
            stage,
            Some(&self.events),
            Some(&self.signal),
            self.handler.as_deref(),
            open_cancellation,
            cancellation.map(|token| (token, self.session_id.as_str(), self.close_timeout)),
            on_message,
        )
    }
}

impl AgentSession<AcpPrompt, AcpResponse, AcpError> for SharedAcpSession {
    fn run(
        &mut self,
        request: AcpPrompt,
        cancellation: &CancellationToken,
    ) -> Result<AcpResponse, AcpError> {
        if self.closed {
            return Err(AcpError::Protocol("session already closed".into()));
        }
        if cancellation.is_cancelled() {
            record_activity(
                &request.activity,
                "cancelled",
                Some(self.session_id.clone()),
            );
            emit_stream(
                &request.stream,
                StreamEvent::cancelled(Some(self.session_id.clone())),
            );
            return Err(AcpError::Cancelled);
        }
        let mut observer =
            TurnObserver::new(self.session_id.clone(), request.activity, request.stream);
        let result = self.call(
            "session/prompt",
            json!({ "sessionId": self.session_id, "prompt": request.content }),
            self.prompt_timeout,
            "prompt",
            Some(cancellation),
            None,
            &mut |message| observer.observe_message(message),
        );
        match result {
            Ok(result) => observer.into_response(&result),
            Err(AcpError::Cancelled) => {
                observer.record_cancelled();
                Err(AcpError::Cancelled)
            }
            Err(error) => Err(error),
        }
    }

    fn close(&mut self) -> Result<(), AcpError> {
        if self.closed {
            return Ok(());
        }
        self.closed = true;
        if !self.process.is_alive() {
            self.process.unregister_session(&self.session_id);
            return Ok(());
        }
        let delete_result = if self.ephemeral {
            let _ = self.call(
                "session/delete",
                json!({ "sessionId": self.session_id }),
                self.close_timeout,
                "session/delete",
                None,
                None,
                &mut |_| {},
            );
            Ok(())
        } else {
            Ok(())
        };
        let close_result = if self.supports_close {
            self.call(
                "session/close",
                json!({ "sessionId": self.session_id }),
                self.close_timeout,
                "session/close",
                None,
                None,
                &mut |_| {},
            )
            .map(|_| ())
        } else {
            Ok(())
        };
        self.process.unregister_session(&self.session_id);
        delete_result.and(close_result)
    }

    fn can_retry_after(&self, error: &AcpError) -> bool {
        !self.closed && matches!(error, AcpError::Remote { .. })
    }
}

impl Drop for SharedAcpSession {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

#[derive(Clone)]
struct SharedProcess(Arc<SharedJsonProcess>);

fn acp_route_key(message: &Value) -> Option<&str> {
    message.pointer("/params/sessionId").and_then(Value::as_str)
}

fn acp_on_unrouted(process: &SharedJsonProcess, message: &Value) {
    if let Some(id) = message.get("id") {
        let _ = process.send(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": { "code": -32601, "message": "unknown ACP session for agent request" }
        }));
    }
}

fn map_transport_error(err: TransportError) -> AcpError {
    match err {
        TransportError::Spawn(io) => AcpError::Spawn(io),
        TransportError::Io(io) => AcpError::Io(io),
        other => AcpError::Protocol(other.to_string()),
    }
}

impl SharedProcess {
    fn spawn(config: &AcpConfig) -> Result<Self, AcpError> {
        let mut process_config = ProcessConfig::new(&config.program, &config.cwd);
        process_config.args = config.args.iter().map(Into::into).collect();
        process_config.env = config
            .env
            .iter()
            .map(|(k, v)| (k.into(), v.into()))
            .collect();
        process_config.inherit_stderr = config.inherit_stderr;
        let process = SharedJsonProcess::spawn(
            &process_config,
            "agentpools-acp-shared-reader",
            acp_route_key,
            Some(acp_on_unrouted),
        )
        .map_err(map_transport_error)?;
        Ok(Self(process))
    }

    fn process_id(&self) -> u32 {
        self.0.process_id()
    }

    fn is_alive(&self) -> bool {
        self.0.is_alive()
    }

    fn register_session(
        &self,
        session_id: &str,
        signal: Option<WakeSignal>,
    ) -> Result<NotifyReceiver<SharedIncoming>, AcpError> {
        self.0
            .register_session_with_signal(session_id, signal)
            .map_err(map_transport_error)
    }

    fn unregister_session(&self, session_id: &str) {
        self.0.unregister_session(session_id);
    }

    fn send(&self, message: &Value) -> Result<(), AcpError> {
        self.0.send(message).map_err(map_transport_error)
    }

    #[allow(clippy::too_many_arguments)]
    fn call(
        &self,
        method: &'static str,
        params: Value,
        timeout: Duration,
        stage: &'static str,
        events: Option<&NotifyReceiver<SharedIncoming>>,
        session_signal: Option<&WakeSignal>,
        handler: Option<&dyn HostRequestHandler>,
        open_cancellation: Option<&CancellationToken>,
        cancel_context: Option<(&CancellationToken, &str, Duration)>,
        on_message: &mut dyn FnMut(&Value),
    ) -> Result<Value, AcpError> {
        let local_signal;
        let signal = match session_signal {
            Some(signal) => signal,
            None => {
                local_signal = WakeSignal::default();
                &local_signal
            }
        };
        let _open_reg = open_cancellation.map(|token| {
            let sig = signal.clone();
            token.register(move || sig.notify())
        });
        let _cancel_reg = cancel_context.map(|(token, _, _)| {
            let sig = signal.clone();
            token.register(move || sig.notify())
        });

        let (id, pending) = self.0.begin_request_with_signal(Some(signal.clone()));
        self.send(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params
        }))?;

        let prompt_deadline = Instant::now() + timeout;
        let mut cancel_deadline = None;
        loop {
            let seen = signal.generation();
            if open_cancellation.is_some_and(CancellationToken::is_cancelled) {
                return Err(AcpError::Cancelled);
            }
            if let Some((cancellation, session_id, cancel_timeout)) = cancel_context
                && cancellation.is_cancelled()
                && cancel_deadline.is_none()
            {
                self.send(&json!({
                    "jsonrpc": "2.0",
                    "method": "session/cancel",
                    "params": { "sessionId": session_id }
                }))?;
                cancel_deadline = Some(Instant::now() + cancel_timeout);
            }

            drain_session_events(self, events, handler, on_message)?;

            match pending.try_recv() {
                Ok(Ok(message)) => {
                    drain_session_events(self, events, handler, on_message)?;
                    if cancel_deadline.is_some()
                        || cancel_context
                            .is_some_and(|(cancellation, _, _)| cancellation.is_cancelled())
                    {
                        return Err(AcpError::Cancelled);
                    }
                    return response_result(&message);
                }
                Ok(Err(error)) => return Err(AcpError::Protocol(error)),
                Err(NotifyTryRecvError::Disconnected) => {
                    return Err(AcpError::Protocol("ACP response router closed".into()));
                }
                Err(NotifyTryRecvError::Empty) => {}
            }

            let deadline = cancel_deadline.unwrap_or(prompt_deadline);
            let remaining = match deadline.checked_duration_since(Instant::now()) {
                Some(remaining) => remaining,
                None if cancel_deadline.is_some() => return Err(AcpError::Cancelled),
                None => return Err(AcpError::Timeout(stage)),
            };
            signal.wait_timeout_since(seen, remaining);
        }
    }
}

fn drain_session_events(
    process: &SharedProcess,
    events: Option<&NotifyReceiver<SharedIncoming>>,
    handler: Option<&dyn HostRequestHandler>,
    on_message: &mut dyn FnMut(&Value),
) -> Result<(), AcpError> {
    let Some(events) = events else {
        return Ok(());
    };
    loop {
        match events.try_recv() {
            Ok(Ok(message)) => {
                if let Some(id) = message.get("id") {
                    let response = host_request_reply(id, &message, handler);
                    process.send(&response)?;
                } else {
                    on_message(&message);
                }
            }
            Ok(Err(error)) => return Err(AcpError::Protocol(error)),
            Err(NotifyTryRecvError::Empty) => return Ok(()),
            Err(NotifyTryRecvError::Disconnected) => {
                return Err(AcpError::Protocol("ACP session router closed".into()));
            }
        }
    }
}

fn host_request_reply(
    id: &Value,
    message: &Value,
    handler: Option<&dyn HostRequestHandler>,
) -> Value {
    let method = message.get("method").and_then(Value::as_str).unwrap_or("");
    let params = message.get("params").unwrap_or(&Value::Null);
    let result = if let Some(handler) = handler {
        handler.handle(method, params)
    } else if method == "session/request_permission" {
        Ok(json!({ "outcome": { "outcome": "cancelled" } }))
    } else {
        Err(AcpError::Protocol(format!(
            "client does not implement {method}"
        )))
    };
    match result {
        Ok(result) => json!({ "jsonrpc": "2.0", "id": id, "result": result }),
        Err(error) => json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": { "code": -32601, "message": error.to_string() }
        }),
    }
}

fn validate_config(config: &AcpConfig) -> Result<(), AcpError> {
    if !config.cwd.is_absolute() {
        return Err(AcpError::InvalidConfig("cwd must be absolute"));
    }
    if config.program.as_os_str().is_empty() {
        return Err(AcpError::InvalidConfig("program is empty"));
    }
    if config.handshake_timeout.is_zero()
        || config.prompt_timeout.is_zero()
        || config.close_timeout.is_zero()
    {
        return Err(AcpError::InvalidConfig("timeouts must be positive"));
    }
    if !config.client_capabilities.is_object() {
        return Err(AcpError::InvalidConfig(
            "client_capabilities must be an object",
        ));
    }
    Ok(())
}
