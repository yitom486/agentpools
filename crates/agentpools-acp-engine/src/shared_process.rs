//! Default shared-process `acp-engine` backend that multiplexes concurrent
//! sessions over one sidecar process per distinct connection profile.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use agentpools::{
    AgentBackend, AgentSession, CancellationToken, StreamEvent, WakeSignal, emit_stream,
    record_activity,
};
use agentpools_transport::{
    NotifyReceiver, NotifyTryRecvError, SharedIncoming, SharedJsonProcess, TransportError,
};
use serde_json::{Value, json};

use crate::{
    AcpEngineConfig, AcpEngineError, AcpEnginePermissionHandler, AcpEnginePrompt,
    AcpEngineResponse, SessionCapabilities, TurnObserver, build_connect_params,
    build_process_config, build_prompt_params, build_session_open_params, build_sidecar_reply,
    close_or_delete_session, is_retryable_remote_error, negotiate_session_options,
    parse_session_capabilities, response_result, validate_config,
};

/// `acp-engine` backend that shares one sidecar process per distinct connection profile.
///
/// Workers with matching `program`, `args`, `env`, `cwd`, `engineRuntime`, and
/// `client/connect` settings share a single `acp-engine` process while owning
/// independent `sessionId`s and running turns concurrently on worker threads.
/// Workers with different connection profiles automatically run in separate
/// profile-grouped processes.
#[derive(Clone, Default)]
pub struct SharedAcpEngineBackend {
    manager: Arc<SharedEngineManager>,
}

impl SharedAcpEngineBackend {
    pub fn new() -> Self {
        Self::default()
    }
}

impl AgentBackend for SharedAcpEngineBackend {
    type Config = AcpEngineConfig;
    type Request = AcpEnginePrompt;
    type Response = AcpEngineResponse;
    type Error = AcpEngineError;
    type Session = SharedAcpEngineSession;

    fn allows_fresh_session(&self, config: &Self::Config) -> bool {
        config.resume_session_id.is_none()
    }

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
struct SharedEngineManager {
    slots: Mutex<Vec<(ProcessSignature, Arc<Mutex<SlotState>>)>>,
}

#[derive(Default)]
struct SlotState {
    process: Option<SharedProcess>,
    capabilities: SessionCapabilities,
}

#[derive(Clone, PartialEq)]
struct ProcessSignature {
    program: PathBuf,
    args: Vec<OsString>,
    env: BTreeMap<String, String>,
    cwd: PathBuf,
    inherit_stderr: bool,
    engine_runtime: String,
    custom_command: Option<String>,
    custom_args: Vec<String>,
    data_dir: Option<PathBuf>,
    proxy: Option<Value>,
    resources: Option<Value>,
    host_capabilities: Option<Value>,
    terminal_env: Option<Value>,
    max_read_bytes: Option<u64>,
    terminal_output_byte_limit: Option<u64>,
    auth_method: Option<String>,
    prompt_idle_timeout: Option<Duration>,
}

impl ProcessSignature {
    fn from_config(config: &AcpEngineConfig) -> Self {
        Self {
            program: config.program.clone(),
            args: config.args.clone(),
            env: config.env.clone(),
            cwd: config.cwd.clone(),
            inherit_stderr: config.inherit_stderr,
            engine_runtime: config.engine_runtime.clone(),
            custom_command: config.custom_command.clone(),
            custom_args: config.custom_args.clone(),
            data_dir: config.data_dir.clone(),
            proxy: config.proxy.clone(),
            resources: config.resources.clone(),
            host_capabilities: config.host_capabilities.clone(),
            terminal_env: config.terminal_env.clone(),
            max_read_bytes: config.max_read_bytes,
            terminal_output_byte_limit: config.terminal_output_byte_limit,
            auth_method: config.auth_method.clone(),
            prompt_idle_timeout: config.prompt_idle_timeout,
        }
    }
}

impl SharedEngineManager {
    fn slot_for(&self, signature: ProcessSignature) -> Arc<Mutex<SlotState>> {
        let mut slots = self.slots.lock().unwrap_or_else(|error| error.into_inner());
        if let Some((_, existing)) = slots.iter().find(|(sig, _)| sig == &signature) {
            return Arc::clone(existing);
        }
        let slot = Arc::new(Mutex::new(SlotState::default()));
        slots.push((signature, Arc::clone(&slot)));
        slot
    }

    fn spawn_and_connect(
        config: &AcpEngineConfig,
        open_cancellation: Option<&CancellationToken>,
    ) -> Result<(SharedProcess, SessionCapabilities), AcpEngineError> {
        let process = SharedProcess::spawn(config)?;
        let connect_result = process.call(
            "client/connect",
            build_connect_params(config),
            config.handshake_timeout,
            "client/connect",
            None,
            None,
            false,
            None,
            open_cancellation,
            None,
            &mut |_| {},
        )?;
        let capabilities = parse_session_capabilities(&connect_result);
        if let Some(method) = &config.auth_method {
            process.call(
                "client/authenticate",
                json!({ "methodId": method }),
                config.handshake_timeout,
                "client/authenticate",
                None,
                None,
                false,
                None,
                open_cancellation,
                None,
                &mut |_| {},
            )?;
        }
        Ok((process, capabilities))
    }

    fn ensure_connected(
        slot: &Mutex<SlotState>,
        config: &AcpEngineConfig,
        open_cancellation: Option<&CancellationToken>,
    ) -> Result<(SharedProcess, SessionCapabilities, bool), AcpEngineError> {
        let mut state = slot.lock().unwrap_or_else(|error| error.into_inner());
        if let Some(process) = &state.process
            && process.is_alive()
        {
            return Ok((process.clone(), state.capabilities, true));
        }
        state.process = None;
        let (process, capabilities) = Self::spawn_and_connect(config, open_cancellation)?;
        state.capabilities = capabilities;
        state.process = Some(process.clone());
        Ok((process, capabilities, false))
    }

    fn replace_disconnected(
        slot: &Mutex<SlotState>,
        failed_process: &SharedProcess,
        config: &AcpEngineConfig,
        open_cancellation: Option<&CancellationToken>,
    ) -> Result<(SharedProcess, SessionCapabilities), AcpEngineError> {
        let mut state = slot.lock().unwrap_or_else(|error| error.into_inner());
        if let Some(current) = &state.process {
            if !Arc::ptr_eq(&current.0, &failed_process.0) && current.is_alive() {
                return Ok((current.clone(), state.capabilities));
            }
            state.process = None;
        }
        let (process, capabilities) = Self::spawn_and_connect(config, open_cancellation)?;
        state.capabilities = capabilities;
        state.process = Some(process.clone());
        Ok((process, capabilities))
    }

    fn open(
        &self,
        config: &AcpEngineConfig,
        open_cancellation: Option<&CancellationToken>,
    ) -> Result<SharedAcpEngineSession, AcpEngineError> {
        validate_config(config)?;
        if open_cancellation.is_some_and(CancellationToken::is_cancelled) {
            return Err(AcpEngineError::Cancelled);
        }

        let slot = self.slot_for(ProcessSignature::from_config(config));
        let (mut process, mut capabilities, reused) =
            Self::ensure_connected(&slot, config, open_cancellation)?;

        let open_params = build_session_open_params(config);
        let created = match process.call(
            "session/open",
            open_params.clone(),
            config.handshake_timeout,
            "session/open",
            None,
            None,
            false,
            None,
            open_cancellation,
            None,
            &mut |_| {},
        ) {
            Ok(created) => created,
            Err(AcpEngineError::Remote { code: -32002, .. }) if reused => {
                // Underlying agent inside the reused sidecar disconnected; respawn once.
                let (fresh_process, fresh_caps) =
                    Self::replace_disconnected(&slot, &process, config, open_cancellation)?;
                process = fresh_process;
                capabilities = fresh_caps;
                process.call(
                    "session/open",
                    open_params,
                    config.handshake_timeout,
                    "session/open",
                    None,
                    None,
                    false,
                    None,
                    open_cancellation,
                    None,
                    &mut |_| {},
                )?
            }
            Err(error) => return Err(error),
        };

        let session_id = created
            .get("sessionId")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| AcpEngineError::Protocol("session/open omitted sessionId".into()))?
            .to_string();
        let signal = WakeSignal::default();
        let events = process.register_session(&session_id, Some(signal.clone()))?;

        let mut session = SharedAcpEngineSession {
            process,
            session_id,
            events,
            signal,
            capabilities,
            ephemeral: config.ephemeral,
            auto_approve_permissions: config.auto_approve_permissions,
            permission_handler: config.permission_handler.clone(),
            prompt_timeout: config.prompt_timeout,
            close_timeout: config.close_timeout,
            selected_model: None,
            selected_effort: None,
            selected_mode: None,
            closed: false,
        };

        let target_session_id = session.session_id.clone();
        let handshake_timeout = config.handshake_timeout;
        let negotiated = negotiate_session_options(
            config,
            &target_session_id,
            &created,
            &mut |method, params| {
                session.call(
                    method,
                    params,
                    handshake_timeout,
                    method,
                    None,
                    open_cancellation,
                    &mut |_| {},
                )
            },
        );

        let (selected_model, selected_effort, selected_mode) = match negotiated {
            Ok(values) => values,
            Err(error) => {
                let _ = session.close();
                return Err(error);
            }
        };
        session.selected_model = selected_model;
        session.selected_effort = selected_effort;
        session.selected_mode = selected_mode;
        Ok(session)
    }
}

/// One session multiplexed on a shared `acp-engine` process. Closing it
/// deletes/closes only its own sessionId while keeping the sidecar alive.
pub struct SharedAcpEngineSession {
    process: SharedProcess,
    session_id: String,
    events: NotifyReceiver<SharedIncoming>,
    signal: WakeSignal,
    capabilities: SessionCapabilities,
    ephemeral: bool,
    auto_approve_permissions: bool,
    permission_handler: Option<Arc<dyn AcpEnginePermissionHandler>>,
    prompt_timeout: Duration,
    close_timeout: Duration,
    selected_model: Option<String>,
    selected_effort: Option<String>,
    selected_mode: Option<String>,
    closed: bool,
}

impl SharedAcpEngineSession {
    pub fn session_id(&self) -> &str {
        &self.session_id
    }

    pub fn process_id(&self) -> u32 {
        self.process.process_id()
    }

    pub fn selected_model(&self) -> Option<&str> {
        self.selected_model.as_deref()
    }

    pub fn selected_effort(&self) -> Option<&str> {
        self.selected_effort.as_deref()
    }

    pub fn selected_mode(&self) -> Option<&str> {
        self.selected_mode.as_deref()
    }

    #[allow(clippy::too_many_arguments)]
    fn call(
        &self,
        method: &'static str,
        params: Value,
        timeout: Duration,
        stage: &'static str,
        cancellation: Option<&CancellationToken>,
        open_cancellation: Option<&CancellationToken>,
        on_message: &mut dyn FnMut(&Value),
    ) -> Result<Value, AcpEngineError> {
        self.process.call(
            method,
            params,
            timeout,
            stage,
            Some(&self.events),
            Some(&self.signal),
            self.auto_approve_permissions,
            self.permission_handler.as_deref(),
            open_cancellation,
            cancellation.map(|token| (token, self.session_id.as_str(), self.close_timeout)),
            on_message,
        )
    }
}

impl AgentSession<AcpEnginePrompt, AcpEngineResponse, AcpEngineError> for SharedAcpEngineSession {
    fn run(
        &mut self,
        request: AcpEnginePrompt,
        cancellation: &CancellationToken,
    ) -> Result<AcpEngineResponse, AcpEngineError> {
        if self.closed {
            return Err(AcpEngineError::Protocol("session already closed".into()));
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
            return Err(AcpEngineError::Cancelled);
        }

        let mut observer =
            TurnObserver::new(self.session_id.clone(), request.activity, request.stream);
        let prompt_params =
            build_prompt_params(&self.session_id, &request.content, self.prompt_timeout);
        let result = self.call(
            "session/prompt",
            prompt_params,
            self.prompt_timeout,
            "session/prompt",
            Some(cancellation),
            None,
            &mut |message| observer.observe_message(message),
        );
        match result {
            Ok(result) => observer.into_response(&result),
            Err(AcpEngineError::Cancelled) => {
                observer.record_cancelled();
                Err(AcpEngineError::Cancelled)
            }
            Err(error) => Err(error),
        }
    }

    fn close(&mut self) -> Result<(), AcpEngineError> {
        if self.closed {
            return Ok(());
        }
        self.closed = true;
        if !self.process.is_alive() {
            self.process.unregister_session(&self.session_id);
            return Ok(());
        }

        let session_id = self.session_id.clone();
        let close_timeout = self.close_timeout;
        let result = close_or_delete_session(self.ephemeral, self.capabilities, |method| {
            self.process
                .call(
                    method,
                    json!({ "sessionId": session_id }),
                    close_timeout,
                    method,
                    None,
                    None,
                    false,
                    None,
                    None,
                    None,
                    &mut |_| {},
                )
                .map(|_| ())
        });
        self.process.unregister_session(&self.session_id);
        result
    }

    fn can_retry_after(&self, error: &AcpEngineError) -> bool {
        !self.closed
            && matches!(error, AcpEngineError::Remote { code, .. } if is_retryable_remote_error(*code))
    }
}

impl Drop for SharedAcpEngineSession {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

#[derive(Clone)]
struct SharedProcess(Arc<SharedJsonProcess>);

fn engine_route_key(message: &Value) -> Option<&str> {
    message.pointer("/params/sessionId").and_then(Value::as_str)
}

fn engine_on_unrouted(process: &SharedJsonProcess, message: &Value) {
    let mut alloc = || process.next_request_id();
    if let Some(reply) = build_sidecar_reply(message, false, None, &mut alloc) {
        let _ = process.send(&reply);
    } else if let Some(id) = message.get("id") {
        let _ = process.send(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": { "code": -32601, "message": "unknown acp-engine session for request" }
        }));
    }
}

fn map_transport_error(err: TransportError) -> AcpEngineError {
    match err {
        TransportError::Spawn(io) => AcpEngineError::Spawn(io),
        TransportError::Io(io) => AcpEngineError::Io(io),
        other => AcpEngineError::Protocol(other.to_string()),
    }
}

impl SharedProcess {
    fn spawn(config: &AcpEngineConfig) -> Result<Self, AcpEngineError> {
        let process_config = build_process_config(config);
        let process = SharedJsonProcess::spawn(
            &process_config,
            "agentpools-acp-engine-shared-reader",
            engine_route_key,
            Some(engine_on_unrouted),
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
    ) -> Result<NotifyReceiver<SharedIncoming>, AcpEngineError> {
        self.0
            .register_session_with_signal(session_id, signal)
            .map_err(map_transport_error)
    }

    fn unregister_session(&self, session_id: &str) {
        self.0.unregister_session(session_id);
    }

    fn send(&self, message: &Value) -> Result<(), AcpEngineError> {
        self.0.send(message).map_err(map_transport_error)
    }

    fn next_request_id(&self) -> u64 {
        self.0.next_request_id()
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
        auto_approve: bool,
        handler: Option<&dyn AcpEnginePermissionHandler>,
        open_cancellation: Option<&CancellationToken>,
        cancel_context: Option<(&CancellationToken, &str, Duration)>,
        on_message: &mut dyn FnMut(&Value),
    ) -> Result<Value, AcpEngineError> {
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

        let deadline_limit = Instant::now() + timeout;
        let mut cancel_deadline = None;
        loop {
            let seen = signal.generation();
            if open_cancellation.is_some_and(CancellationToken::is_cancelled) {
                return Err(AcpEngineError::Cancelled);
            }
            if let Some((cancellation, session_id, cancel_timeout)) = cancel_context
                && cancellation.is_cancelled()
                && cancel_deadline.is_none()
            {
                let cancel_id = self.next_request_id();
                self.send(&json!({
                    "jsonrpc": "2.0",
                    "id": cancel_id,
                    "method": "session/cancel",
                    "params": { "sessionId": session_id }
                }))?;
                cancel_deadline = Some(Instant::now() + cancel_timeout);
            }

            drain_session_events(self, events, auto_approve, handler, on_message)?;

            match pending.try_recv() {
                Ok(Ok(message)) => {
                    drain_session_events(self, events, auto_approve, handler, on_message)?;
                    if let Some((token, _, _)) = cancel_context {
                        return super::prompt_result(
                            &message,
                            cancel_deadline.is_some() || token.is_cancelled(),
                        );
                    }
                    return response_result(&message);
                }
                Ok(Err(error)) => return Err(AcpEngineError::Protocol(error)),
                Err(NotifyTryRecvError::Disconnected) => {
                    return Err(AcpEngineError::Protocol(
                        "acp-engine response router closed".into(),
                    ));
                }
                Err(NotifyTryRecvError::Empty) => {}
            }

            let deadline = cancel_deadline.unwrap_or(deadline_limit);
            let remaining = match deadline.checked_duration_since(Instant::now()) {
                Some(remaining) => remaining,
                None if cancel_deadline.is_some() => return Err(AcpEngineError::CancelUnconfirmed),
                None => return Err(AcpEngineError::Timeout(stage)),
            };
            signal.wait_timeout_since(seen, remaining);
        }
    }
}

fn drain_session_events(
    process: &SharedProcess,
    events: Option<&NotifyReceiver<SharedIncoming>>,
    auto_approve: bool,
    handler: Option<&dyn AcpEnginePermissionHandler>,
    on_message: &mut dyn FnMut(&Value),
) -> Result<(), AcpEngineError> {
    let Some(events) = events else {
        return Ok(());
    };
    loop {
        match events.try_recv() {
            Ok(Ok(message)) => {
                on_message(&message);
                let mut alloc = || process.next_request_id();
                if let Some(reply) =
                    build_sidecar_reply(&message, auto_approve, handler, &mut alloc)
                {
                    process.send(&reply)?;
                }
            }
            Ok(Err(error)) => return Err(AcpEngineError::Protocol(error)),
            Err(NotifyTryRecvError::Empty) => return Ok(()),
            Err(NotifyTryRecvError::Disconnected) => {
                return Err(AcpEngineError::Protocol(
                    "acp-engine session router closed".into(),
                ));
            }
        }
    }
}
