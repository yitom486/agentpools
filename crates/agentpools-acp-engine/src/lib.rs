//! Sidecar adapter for `@yitom/acp-client` (`acp-engine`) over stdio JSON-RPC.
//!
//! By default in multi-runtime pools and [`AcpEnginePoolOptions::build`],
//! workers sharing the same connection profile multiplex sessions over one
//! shared `acp-engine` sidecar process ([`SharedAcpEngineBackend`]). Callers
//! can opt into per-worker isolated sidecar processes ([`AcpEngineBackend`])
//! either via [`AcpEnginePoolOptions::build_standalone`] or `sharedProcess: false`.

mod interop;
mod shared_process;

pub use interop::{
    ACP_ENGINE_POOL_API_VERSION, AcpEngineAgentOptions, AcpEnginePoolBuildError,
    AcpEnginePoolOptions, AcpEngineTimeoutOptions,
};
pub use shared_process::{SharedAcpEngineBackend, SharedAcpEngineSession};

use std::collections::{BTreeMap, VecDeque};
use std::ffi::OsString;
use std::fmt;
use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use agentpools::{
    ActivitySink, AgentBackend, AgentSession, CancellationToken, StreamEvent, StreamSender,
    emit_stream, record_activity, record_activity_detail,
};
use agentpools_transport::{JsonProcess, ProcessConfig, TransportError};
use serde_json::{Map, Value, json};

/// Default executable used when `program` is omitted.
pub const DEFAULT_ACP_ENGINE_PROGRAM: &str = "acp-engine";
/// Default `@yitom/acp-client` runtime id passed to `client/connect`.
pub const DEFAULT_ACP_ENGINE_RUNTIME: &str = "codex-acp";

/// Custom handler for incoming `permission/request` notifications from `acp-engine`.
///
/// Implementations must return a valid ACP permission outcome object, e.g.
/// `{"outcome": "selected", "optionId": "..."}` or `{"outcome": "cancelled"}`.
pub trait AcpEnginePermissionHandler: Send + Sync {
    fn handle(&self, params: &Value) -> Value;
}

/// Launch, connection, and session options for an `acp-engine` worker.
#[derive(Clone)]
pub struct AcpEngineConfig {
    /// Sidecar executable (`acp-engine`, `node`, bundled binary, etc.).
    pub program: PathBuf,
    /// CLI arguments passed when spawning `program` (e.g. `["/path/to/sidecar.cjs"]`).
    pub args: Vec<OsString>,
    /// Extra environment variables merged into both the sidecar child process and `client/connect.env`.
    pub env: BTreeMap<String, String>,
    /// Absolute workspace root sent to `client/connect.workspaceRoot`.
    pub cwd: PathBuf,
    /// `@yitom/acp-client` runtime ID sent to `client/connect.runtime` (e.g. `"codex-acp"`, `"claude-sdk"`).
    pub engine_runtime: String,
    /// Optional custom agent binary command passed to `client/connect.customCommand`.
    pub custom_command: Option<String>,
    /// Optional arguments paired with `custom_command` (`client/connect.customArgs`).
    pub custom_args: Vec<String>,
    /// Optional data directory passed to `client/connect.dataDir`.
    pub data_dir: Option<PathBuf>,
    /// Optional proxy configuration object passed to `client/connect.proxy`.
    pub proxy: Option<Value>,
    /// Optional resources configuration passed to `client/connect.resources`.
    pub resources: Option<Value>,
    /// Optional host capabilities passed to `client/connect.hostCapabilities`.
    pub host_capabilities: Option<Value>,
    /// Optional terminal env policy passed to `client/connect.terminalEnv`.
    pub terminal_env: Option<Value>,
    /// Optional `client/connect.maxReadBytes`.
    pub max_read_bytes: Option<u64>,
    /// Optional `client/connect.terminalOutputByteLimit`.
    pub terminal_output_byte_limit: Option<u64>,
    /// Optional authentication method sent to `client/authenticate`.
    pub auth_method: Option<String>,
    /// MCP server entries forwarded to `session/open.mcpServers` (ACP array format).
    pub mcp_servers: Vec<Value>,
    /// Optional trusted MCP tool rules forwarded to `session/open.trustedMcpTools`.
    pub trusted_mcp_tools: Option<Vec<Value>>,
    /// Optional session id to resume/load in `session/open.resumeSessionId`.
    pub resume_session_id: Option<String>,
    /// Optional restore policy (`"restore-or-create"` | `"restore-only"`).
    pub restore_policy: Option<String>,
    /// Optional codeMode flag passed to `session/open.codeMode` (`true` -> `"on"`, `false` -> `"off"`).
    pub code_mode: Option<bool>,
    /// Optional suppressReplayUpdates flag passed to `session/open.suppressReplayUpdates`.
    pub suppress_replay_updates: Option<bool>,
    /// Optional runtime-specific `session/open.nativeOptions`.
    pub native_options: Option<Value>,
    /// Requested ACP model config option (`session/set_config` `configId = "model"`).
    pub model: Option<String>,
    /// Requested ACP reasoning effort (`thought_level`, `reasoning_effort`, or `effort`).
    pub effort: Option<String>,
    /// Requested ACP session mode (`session/set_mode` `modeId`).
    pub mode: Option<String>,
    /// Additional `session/set_config` overrides (`configId -> string | boolean`).
    pub config_options: BTreeMap<String, Value>,
    /// Explicit programmatic handler for `permission/request`. Wins over `auto_approve_permissions`.
    pub permission_handler: Option<Arc<dyn AcpEnginePermissionHandler>>,
    /// Opt-in unattended approval for `permission/request` (never approves `nonAutoApprovable: true`).
    pub auto_approve_permissions: bool,
    pub handshake_timeout: Duration,
    pub prompt_timeout: Duration,
    pub prompt_idle_timeout: Option<Duration>,
    pub close_timeout: Duration,
    pub inherit_stderr: bool,
    /// When `true` (default), closing the session invokes `session/delete` if advertised.
    pub ephemeral: bool,
}

impl fmt::Debug for AcpEngineConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AcpEngineConfig")
            .field("program", &self.program)
            .field("args", &self.args)
            .field("cwd", &self.cwd)
            .field("engine_runtime", &self.engine_runtime)
            .field("custom_command", &self.custom_command)
            .field("model", &self.model)
            .field("effort", &self.effort)
            .field("mode", &self.mode)
            .field("ephemeral", &self.ephemeral)
            .field("auto_approve_permissions", &self.auto_approve_permissions)
            .finish_non_exhaustive()
    }
}

impl AcpEngineConfig {
    pub fn new(cwd: impl Into<PathBuf>) -> Self {
        Self {
            program: PathBuf::from(DEFAULT_ACP_ENGINE_PROGRAM),
            args: Vec::new(),
            env: BTreeMap::new(),
            cwd: cwd.into(),
            engine_runtime: DEFAULT_ACP_ENGINE_RUNTIME.to_owned(),
            custom_command: None,
            custom_args: Vec::new(),
            data_dir: None,
            proxy: None,
            resources: None,
            host_capabilities: None,
            terminal_env: None,
            max_read_bytes: None,
            terminal_output_byte_limit: None,
            auth_method: None,
            mcp_servers: Vec::new(),
            trusted_mcp_tools: None,
            resume_session_id: None,
            restore_policy: None,
            code_mode: None,
            suppress_replay_updates: None,
            native_options: None,
            model: None,
            effort: None,
            mode: None,
            config_options: BTreeMap::new(),
            permission_handler: None,
            auto_approve_permissions: false,
            handshake_timeout: Duration::from_secs(30),
            prompt_timeout: Duration::from_secs(300),
            prompt_idle_timeout: None,
            close_timeout: Duration::from_secs(3),
            inherit_stderr: false,
            ephemeral: true,
        }
    }

    pub fn with_program(mut self, program: impl Into<PathBuf>) -> Self {
        self.program = program.into();
        self
    }

    pub fn with_arg(mut self, arg: impl Into<OsString>) -> Self {
        self.args.push(arg.into());
        self
    }

    pub fn with_args<I, S>(mut self, args: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<OsString>,
    {
        self.args.extend(args.into_iter().map(Into::into));
        self
    }

    pub fn with_env(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.env.insert(key.into(), value.into());
        self
    }

    pub fn with_engine_runtime(mut self, runtime: impl Into<String>) -> Self {
        self.engine_runtime = runtime.into();
        self
    }

    pub fn with_custom_command(mut self, command: impl Into<String>) -> Self {
        self.custom_command = Some(command.into());
        self
    }

    pub fn with_custom_args<I, S>(mut self, args: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.custom_args.extend(args.into_iter().map(Into::into));
        self
    }

    pub fn with_model(mut self, model: impl Into<String>) -> Self {
        self.model = Some(model.into());
        self
    }

    pub fn with_effort(mut self, effort: impl Into<String>) -> Self {
        self.effort = Some(effort.into());
        self
    }

    pub fn with_mode(mut self, mode: impl Into<String>) -> Self {
        self.mode = Some(mode.into());
        self
    }

    pub fn with_config_option(mut self, id: impl Into<String>, value: Value) -> Self {
        self.config_options.insert(id.into(), value);
        self
    }

    pub fn with_auto_approve_permissions(mut self, auto: bool) -> Self {
        self.auto_approve_permissions = auto;
        self
    }

    pub fn with_ephemeral(mut self, ephemeral: bool) -> Self {
        self.ephemeral = ephemeral;
        self
    }
}

#[derive(Debug)]
pub enum AcpEngineError {
    InvalidConfig(&'static str),
    Spawn(io::Error),
    Io(io::Error),
    Protocol(String),
    Remote {
        code: i64,
        message: String,
    },
    Timeout(&'static str),
    Cancelled,
    /// The prompt never confirmed a cancelled stop reason. Do not reuse or replay it.
    CancelUnconfirmed,
    NoOutput,
}

impl fmt::Display for AcpEngineError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfig(message) => {
                write!(f, "invalid acp-engine configuration: {message}")
            }
            Self::Spawn(error) => write!(f, "cannot start acp-engine: {error}"),
            Self::Io(error) => write!(f, "acp-engine I/O failed: {error}"),
            Self::Protocol(message) => write!(f, "acp-engine protocol failed: {message}"),
            Self::Remote { code, message } => write!(f, "acp-engine error {code}: {message}"),
            Self::Timeout(stage) => write!(f, "acp-engine {stage} timed out"),
            Self::Cancelled => write!(f, "acp-engine prompt cancelled"),
            Self::CancelUnconfirmed => write!(f, "acp-engine cancellation unconfirmed"),
            Self::NoOutput => write!(f, "acp-engine returned no text"),
        }
    }
}

impl std::error::Error for AcpEngineError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Spawn(error) | Self::Io(error) => Some(error),
            _ => None,
        }
    }
}

impl From<TransportError> for AcpEngineError {
    fn from(err: TransportError) -> Self {
        match err {
            TransportError::Spawn(e) => Self::Spawn(e),
            TransportError::Io(e) => Self::Io(e),
            TransportError::Protocol(e) => Self::Protocol(e),
            TransportError::Remote(message) => Self::Remote {
                code: -32603,
                message,
            },
            TransportError::Timeout => Self::Timeout("transport timeout"),
            TransportError::Cancelled => Self::Cancelled,
        }
    }
}

/// Prompt sent to an `acp-engine` session.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AcpEnginePrompt {
    pub content: Vec<Value>,
    #[serde(skip)]
    pub activity: Option<ActivitySink>,
    #[serde(skip)]
    pub stream: Option<StreamSender>,
}

impl AcpEnginePrompt {
    pub fn text(text: impl Into<String>) -> Self {
        Self {
            content: vec![json!({ "type": "text", "text": text.into() })],
            activity: None,
            stream: None,
        }
    }

    pub fn from_content(content: Vec<Value>) -> Self {
        Self {
            content,
            activity: None,
            stream: None,
        }
    }

    pub fn with_activity(mut self, activity: ActivitySink) -> Self {
        self.activity = Some(activity);
        self
    }

    pub fn with_stream(mut self, stream: StreamSender) -> Self {
        self.stream = Some(stream);
        self
    }

    pub fn with_retry_feedback(&self, feedback: impl Into<String>) -> Self {
        let mut content = Vec::with_capacity(self.content.len() + 1);
        content.push(json!({ "type": "text", "text": feedback.into() }));
        content.extend(self.content.iter().cloned());
        Self {
            content,
            activity: self.activity.clone(),
            stream: self.stream.clone(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AcpEngineResponse {
    pub text: String,
    pub stop_reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<Value>,
}

/// Dedicated 1:1 `acp-engine` sidecar backend (one process per worker).
#[derive(Default, Clone, Copy)]
pub struct AcpEngineBackend;

impl AgentBackend for AcpEngineBackend {
    type Config = AcpEngineConfig;
    type Request = AcpEnginePrompt;
    type Response = AcpEngineResponse;
    type Error = AcpEngineError;
    type Session = AcpEngineSession;

    fn allows_fresh_session(&self, config: &Self::Config) -> bool {
        config.resume_session_id.is_none()
    }

    fn open(&self, config: &Self::Config) -> Result<Self::Session, Self::Error> {
        AcpEngineSession::open_with_cancellation(config, None)
    }

    fn open_with_cancellation(
        &self,
        config: &Self::Config,
        cancellation: &CancellationToken,
    ) -> Result<Self::Session, Self::Error> {
        AcpEngineSession::open_with_cancellation(config, Some(cancellation))
    }
}

#[derive(Clone, Copy, Default)]
pub(crate) struct SessionCapabilities {
    pub(crate) supports_close: bool,
    pub(crate) supports_delete: bool,
}

/// One live `acp-engine` child process and session, owned by a single pool worker.
pub struct AcpEngineSession {
    process: JsonProcess,
    session_id: String,
    capabilities: SessionCapabilities,
    ephemeral: bool,
    auto_approve_permissions: bool,
    permission_handler: Option<Arc<dyn AcpEnginePermissionHandler>>,
    prompt_timeout: Duration,
    close_timeout: Duration,
    next_id: u64,
    pending_events: VecDeque<Value>,
    selected_model: Option<String>,
    selected_effort: Option<String>,
    selected_mode: Option<String>,
    closed: bool,
}

impl AcpEngineSession {
    fn open_with_cancellation(
        config: &AcpEngineConfig,
        cancellation: Option<&CancellationToken>,
    ) -> Result<Self, AcpEngineError> {
        validate_config(config)?;
        if cancellation.is_some_and(CancellationToken::is_cancelled) {
            return Err(AcpEngineError::Cancelled);
        }

        let process = JsonProcess::spawn(&build_process_config(config))?;
        let mut session = Self {
            process,
            session_id: String::new(),
            capabilities: SessionCapabilities::default(),
            ephemeral: config.ephemeral,
            auto_approve_permissions: config.auto_approve_permissions,
            permission_handler: config.permission_handler.clone(),
            prompt_timeout: config.prompt_timeout,
            close_timeout: config.close_timeout,
            next_id: 1,
            pending_events: VecDeque::new(),
            selected_model: None,
            selected_effort: None,
            selected_mode: None,
            closed: false,
        };

        let connect_result = session.call_with_cancellation(
            "client/connect",
            build_connect_params(config),
            config.handshake_timeout,
            "client/connect",
            cancellation,
        )?;
        session.capabilities = parse_session_capabilities(&connect_result);

        if let Some(method) = &config.auth_method {
            session.call_with_cancellation(
                "client/authenticate",
                json!({ "methodId": method }),
                config.handshake_timeout,
                "client/authenticate",
                cancellation,
            )?;
        }

        let created = session.call_with_cancellation(
            "session/open",
            build_session_open_params(config),
            config.handshake_timeout,
            "session/open",
            cancellation,
        )?;
        let session_id = created
            .get("sessionId")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| AcpEngineError::Protocol("session/open omitted sessionId".into()))?
            .to_string();
        session.session_id = session_id.clone();

        let handshake_timeout = config.handshake_timeout;
        let negotiated =
            negotiate_session_options(config, &session_id, &created, &mut |method, params| {
                session.call_with_cancellation(
                    method,
                    params,
                    handshake_timeout,
                    method,
                    cancellation,
                )
            });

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

    fn alloc_id(&mut self) -> u64 {
        let id = self.next_id;
        self.next_id = self.next_id.saturating_add(1);
        id
    }

    fn send_request(&mut self, method: &str, params: Value) -> Result<u64, AcpEngineError> {
        let id = self.alloc_id();
        self.process.send(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params
        }))?;
        Ok(id)
    }

    fn receive_until(
        &mut self,
        deadline: Instant,
        stage: &'static str,
        cancellation: Option<&CancellationToken>,
    ) -> Result<Value, AcpEngineError> {
        if let Some(msg) = self.pending_events.pop_front() {
            return Ok(msg);
        }
        if deadline.checked_duration_since(Instant::now()).is_none() {
            return Err(AcpEngineError::Timeout(stage));
        }
        match self.process.receive_fresh(deadline, cancellation) {
            Ok(message) => Ok(message),
            Err(TransportError::Timeout) => Err(AcpEngineError::Timeout(stage)),
            Err(other) => Err(AcpEngineError::from(other)),
        }
    }

    fn call_with_cancellation(
        &mut self,
        method: &'static str,
        params: Value,
        timeout: Duration,
        stage: &'static str,
        cancellation: Option<&CancellationToken>,
    ) -> Result<Value, AcpEngineError> {
        let id = self.send_request(method, params)?;
        let deadline = Instant::now() + timeout;
        loop {
            let message = self.receive_until(deadline, stage, cancellation)?;
            if response_id(&message) == Some(id) {
                return response_result(&message);
            }
            self.handle_side_message(&message)?;
        }
    }

    fn handle_side_message(&mut self, message: &Value) -> Result<(), AcpEngineError> {
        let auto_approve = self.auto_approve_permissions;
        let handler = self.permission_handler.clone();
        let next_id = &mut self.next_id;
        let mut alloc = || {
            let id = *next_id;
            *next_id = next_id.saturating_add(1);
            id
        };
        if let Some(reply) =
            build_sidecar_reply(message, auto_approve, handler.as_deref(), &mut alloc)
        {
            self.process.send(&reply)?;
        }
        Ok(())
    }
}

impl AgentSession<AcpEnginePrompt, AcpEngineResponse, AcpEngineError> for AcpEngineSession {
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
        let id = self.send_request("session/prompt", prompt_params)?;

        let prompt_deadline = Instant::now() + self.prompt_timeout;
        let mut cancel_deadline = None;
        loop {
            if cancellation.is_cancelled() && cancel_deadline.is_none() {
                self.send_request("session/cancel", json!({ "sessionId": self.session_id }))?;
                cancel_deadline = Some(Instant::now() + self.close_timeout);
            }
            let deadline = cancel_deadline.unwrap_or(prompt_deadline);
            let active_cancel = cancel_deadline.is_none().then_some(cancellation);
            let message = match self.receive_until(deadline, "session/prompt", active_cancel) {
                Ok(message) => message,
                Err(AcpEngineError::Cancelled) if cancel_deadline.is_none() => continue,
                Err(AcpEngineError::Timeout(_)) if cancel_deadline.is_some() => {
                    return Err(AcpEngineError::CancelUnconfirmed);
                }
                Err(error) => return Err(error),
            };
            if response_id(&message) == Some(id) {
                let result = prompt_result(
                    &message,
                    cancel_deadline.is_some() || cancellation.is_cancelled(),
                );
                if matches!(result, Err(AcpEngineError::Cancelled)) {
                    observer.record_cancelled();
                }
                return observer.into_response(&result?);
            }
            observer.observe_message(&message);
            self.handle_side_message(&message)?;
        }
    }

    fn close(&mut self) -> Result<(), AcpEngineError> {
        if self.closed {
            return Ok(());
        }
        self.closed = true;
        let teardown_result = if !self.session_id.is_empty() {
            close_or_delete_session(self.ephemeral, self.capabilities, |method| {
                self.call_with_cancellation(
                    method,
                    json!({ "sessionId": self.session_id }),
                    self.close_timeout,
                    method,
                    None,
                )
                .map(|_| ())
            })
        } else {
            Ok(())
        };
        let process_result = self.process.close().map_err(AcpEngineError::from);
        teardown_result.and(process_result)
    }

    fn can_retry_after(&self, error: &AcpEngineError) -> bool {
        !self.closed
            && matches!(error, AcpEngineError::Remote { code, .. } if is_retryable_remote_error(*code))
    }
}

impl Drop for AcpEngineSession {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

pub(crate) fn is_retryable_remote_error(code: i64) -> bool {
    !matches!(code, -32002 | -32004 | -32800)
}

pub(crate) fn close_or_delete_session<F>(
    ephemeral: bool,
    capabilities: SessionCapabilities,
    mut rpc: F,
) -> Result<(), AcpEngineError>
where
    F: FnMut(&'static str) -> Result<(), AcpEngineError>,
{
    let ignore_benign = |res: Result<(), AcpEngineError>| match res {
        Ok(()) => Ok(()),
        Err(AcpEngineError::Remote {
            code: -32601 | -32004 | -32002,
            ..
        }) => Ok(()),
        Err(err) => Err(err),
    };

    if ephemeral && capabilities.supports_delete {
        match rpc("session/delete") {
            Ok(()) => return Ok(()),
            Err(AcpEngineError::Remote {
                code: -32004 | -32002,
                ..
            }) => {
                return Ok(());
            }
            Err(first_err) => {
                if capabilities.supports_close {
                    return ignore_benign(rpc("session/close"));
                }
                return ignore_benign(Err(first_err));
            }
        }
    }

    if capabilities.supports_close {
        return ignore_benign(rpc("session/close"));
    }

    Ok(())
}

pub(crate) fn validate_config(config: &AcpEngineConfig) -> Result<(), AcpEngineError> {
    if !config.cwd.is_absolute() {
        return Err(AcpEngineError::InvalidConfig("cwd must be absolute"));
    }
    if config.program.as_os_str().is_empty() {
        return Err(AcpEngineError::InvalidConfig("program is empty"));
    }
    let has_custom = config
        .custom_command
        .as_deref()
        .is_some_and(|cmd| !cmd.trim().is_empty());
    if config.engine_runtime.trim().is_empty() && !has_custom {
        return Err(AcpEngineError::InvalidConfig(
            "engineRuntime or customCommand must be set",
        ));
    }
    if config.handshake_timeout.is_zero()
        || config.prompt_timeout.is_zero()
        || config.close_timeout.is_zero()
    {
        return Err(AcpEngineError::InvalidConfig("timeouts must be positive"));
    }
    for value in config.config_options.values() {
        if !value.is_string() && !value.is_boolean() {
            return Err(AcpEngineError::InvalidConfig(
                "configOptions values must be strings or booleans",
            ));
        }
    }
    Ok(())
}

pub(crate) fn build_process_config(config: &AcpEngineConfig) -> ProcessConfig {
    let mut process_config = ProcessConfig::new(&config.program, &config.cwd);
    process_config.args = config.args.clone();
    process_config.env = config
        .env
        .iter()
        .map(|(k, v)| (OsString::from(k), OsString::from(v)))
        .collect();
    process_config.inherit_stderr = config.inherit_stderr;
    process_config
}

pub(crate) fn build_connect_params(config: &AcpEngineConfig) -> Value {
    let mut map = Map::new();
    map.insert("runtime".into(), json!(config.engine_runtime));
    map.insert(
        "workspaceRoot".into(),
        json!(config.cwd.to_string_lossy().into_owned()),
    );
    map.insert(
        "clientInfo".into(),
        json!({
            "name": "agentpools-acp-engine",
            "version": env!("CARGO_PKG_VERSION")
        }),
    );
    map.insert(
        "requestTimeoutMs".into(),
        json!(config.handshake_timeout.as_millis() as u64),
    );
    map.insert(
        "promptMaxDurationMs".into(),
        json!(config.prompt_timeout.as_millis() as u64),
    );
    if let Some(idle) = config.prompt_idle_timeout {
        map.insert("promptIdleTimeoutMs".into(), json!(idle.as_millis() as u64));
    }
    if !config.env.is_empty() {
        map.insert("env".into(), json!(config.env));
    }
    if let Some(custom_command) = &config.custom_command {
        map.insert("customCommand".into(), json!(custom_command));
        if !config.custom_args.is_empty() {
            map.insert("customArgs".into(), json!(config.custom_args));
        }
    }
    if let Some(data_dir) = &config.data_dir {
        map.insert(
            "dataDir".into(),
            json!(data_dir.to_string_lossy().into_owned()),
        );
    }
    if let Some(proxy) = &config.proxy {
        map.insert("proxy".into(), proxy.clone());
    }
    if let Some(resources) = &config.resources {
        map.insert("resources".into(), resources.clone());
    }
    if let Some(host_capabilities) = &config.host_capabilities {
        map.insert("hostCapabilities".into(), host_capabilities.clone());
    }
    if let Some(terminal_env) = &config.terminal_env {
        map.insert("terminalEnv".into(), terminal_env.clone());
    }
    if let Some(max_read_bytes) = config.max_read_bytes {
        map.insert("maxReadBytes".into(), json!(max_read_bytes));
    }
    if let Some(limit) = config.terminal_output_byte_limit {
        map.insert("terminalOutputByteLimit".into(), json!(limit));
    }
    Value::Object(map)
}

pub(crate) fn parse_session_capabilities(connect_result: &Value) -> SessionCapabilities {
    let cap_root = connect_result.pointer("/initResponse/agentCapabilities");
    let truthy = |value: Option<&Value>| value.is_some_and(|v| !v.is_null() && v != false);
    let supports_close = cap_root.is_some_and(|caps| {
        truthy(caps.pointer("/sessionCapabilities/close")) || truthy(caps.pointer("/session/close"))
    });
    let supports_delete = cap_root.is_some_and(|caps| {
        truthy(caps.pointer("/sessionCapabilities/delete"))
            || truthy(caps.pointer("/session/delete"))
    });
    SessionCapabilities {
        supports_close,
        supports_delete,
    }
}

pub(crate) fn build_session_open_params(config: &AcpEngineConfig) -> Value {
    let mut map = Map::new();
    map.insert("mcpServers".into(), json!(config.mcp_servers));
    if let Some(trusted) = &config.trusted_mcp_tools {
        map.insert("trustedMcpTools".into(), json!(trusted));
    }
    if let Some(resume) = &config.resume_session_id {
        map.insert("resumeSessionId".into(), json!(resume));
    }
    if let Some(policy) = &config.restore_policy {
        map.insert("restorePolicy".into(), json!(policy));
    }
    if let Some(code_mode) = config.code_mode {
        map.insert(
            "codeMode".into(),
            json!(if code_mode { "on" } else { "off" }),
        );
    }
    if let Some(suppress) = config.suppress_replay_updates {
        map.insert("suppressReplayUpdates".into(), json!(suppress));
    }
    if let Some(native) = &config.native_options {
        map.insert("nativeOptions".into(), native.clone());
    }
    Value::Object(map)
}

pub(crate) fn build_prompt_params(
    session_id: &str,
    content: &[Value],
    prompt_timeout: Duration,
) -> Value {
    let max_duration_ms = prompt_timeout.as_millis() as u64;
    if content.is_empty() {
        return json!({
            "sessionId": session_id,
            "promptText": "",
            "maxDurationMs": max_duration_ms
        });
    }
    if content.len() == 1
        && content[0].get("type").and_then(Value::as_str) == Some("text")
        && let Some(text) = content[0].get("text").and_then(Value::as_str)
    {
        return json!({
            "sessionId": session_id,
            "promptText": text,
            "maxDurationMs": max_duration_ms
        });
    }
    json!({
        "sessionId": session_id,
        "promptText": "",
        "blocks": content,
        "maxDurationMs": max_duration_ms
    })
}

fn response_id(message: &Value) -> Option<u64> {
    message.get("id").and_then(Value::as_u64)
}

// The cancel RPC acknowledges delivery. Only the original prompt can confirm termination.
fn prompt_result(message: &Value, cancelling: bool) -> Result<Value, AcpEngineError> {
    let result = response_result(message)?;
    let stop = result
        .get("result")
        .unwrap_or(&result)
        .get("stopReason")
        .and_then(Value::as_str);
    if stop == Some("cancelled") {
        Err(AcpEngineError::Cancelled)
    } else if cancelling {
        Err(AcpEngineError::CancelUnconfirmed)
    } else {
        Ok(result)
    }
}

pub(crate) fn response_result(message: &Value) -> Result<Value, AcpEngineError> {
    if let Some(error) = message.get("error") {
        return Err(AcpEngineError::Remote {
            code: error.get("code").and_then(Value::as_i64).unwrap_or(-32000),
            message: error
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("acp-engine rejected request")
                .to_string(),
        });
    }
    message
        .get("result")
        .cloned()
        .ok_or_else(|| AcpEngineError::Protocol("response omitted result".into()))
}

fn extract_config_options_array(response: &Value) -> Option<&Vec<Value>> {
    response
        .pointer("/result/configOptions")
        .and_then(Value::as_array)
        .or_else(|| response.get("result").and_then(Value::as_array))
        .or_else(|| response.get("configOptions").and_then(Value::as_array))
}

fn selected_config_value<'a>(response: &'a Value, id: &str) -> Option<&'a Value> {
    let options = extract_config_options_array(response)?;
    let entry = options.iter().find(|option| {
        option
            .get("id")
            .or_else(|| option.get("configId"))
            .and_then(Value::as_str)
            == Some(id)
    })?;
    entry.get("currentValue")
}

fn is_effort_config_id(id: &str) -> bool {
    matches!(id, "thought_level" | "reasoning_effort" | "effort")
}

fn detect_effort_option(response: &Value) -> Option<(&str, Option<&str>)> {
    if let Some(options) = extract_config_options_array(response) {
        let matched = options
            .iter()
            .find(|opt| opt.get("category").and_then(Value::as_str) == Some("thought_level"))
            .or_else(|| {
                ["thought_level", "reasoning_effort", "effort"]
                    .iter()
                    .find_map(|id| {
                        options.iter().find(|opt| {
                            opt.get("id")
                                .or_else(|| opt.get("configId"))
                                .and_then(Value::as_str)
                                == Some(*id)
                        })
                    })
            });
        if let Some(matched) = matched
            && let Some(id) = matched
                .get("id")
                .or_else(|| matched.get("configId"))
                .and_then(Value::as_str)
        {
            let current = matched.get("currentValue").and_then(Value::as_str);
            return Some((id, current));
        }
    }
    let fallback = response
        .pointer("/modelOptions/current_reasoning_effort")
        .and_then(Value::as_str)?;
    Some(("reasoning_effort", Some(fallback)))
}

fn extract_model_value(response: &Value) -> Option<&str> {
    selected_config_value(response, "model")
        .and_then(Value::as_str)
        .or_else(|| {
            response
                .pointer("/modelOptions/current_model_id")
                .and_then(Value::as_str)
        })
}

pub(crate) type NegotiatedOptions = (Option<String>, Option<String>, Option<String>);

pub(crate) fn negotiate_session_options(
    config: &AcpEngineConfig,
    session_id: &str,
    created: &Value,
    call: &mut dyn FnMut(&'static str, Value) -> Result<Value, AcpEngineError>,
) -> Result<NegotiatedOptions, AcpEngineError> {
    let mut latest = created.clone();
    let mut current_model = extract_model_value(&latest).map(str::to_string);
    if let Some(requested_model) = &config.model {
        let response = call(
            "session/set_config",
            json!({
                "sessionId": session_id,
                "configId": "model",
                "value": requested_model
            }),
        )?;
        let actual = extract_model_value(&response).ok_or_else(|| {
            AcpEngineError::Protocol("model config response omitted selected model".into())
        })?;
        if actual != requested_model {
            return Err(AcpEngineError::Protocol(format!(
                "requested model {requested_model}, Agent selected {actual}"
            )));
        }
        current_model = Some(actual.to_string());
        latest = response;
    }

    let mut current_effort =
        detect_effort_option(&latest).and_then(|(_, value)| value.map(str::to_string));
    if let Some(requested_effort) = &config.effort {
        let effort_id = detect_effort_option(&latest)
            .map(|(id, _)| id.to_string())
            .unwrap_or_else(|| "reasoning_effort".to_string());
        let response = call(
            "session/set_config",
            json!({
                "sessionId": session_id,
                "configId": effort_id,
                "value": requested_effort
            }),
        )?;
        let actual = selected_config_value(&response, &effort_id)
            .and_then(Value::as_str)
            .or_else(|| detect_effort_option(&response).and_then(|(_, val)| val))
            .ok_or_else(|| {
                AcpEngineError::Protocol("effort config response omitted selected effort".into())
            })?;
        if actual != requested_effort {
            return Err(AcpEngineError::Protocol(format!(
                "requested effort {requested_effort}, Agent selected {actual}"
            )));
        }
        current_effort = Some(actual.to_string());
    }

    for (config_id, requested_value) in &config.config_options {
        let response = call(
            "session/set_config",
            json!({
                "sessionId": session_id,
                "configId": config_id,
                "value": requested_value
            }),
        )?;
        let actual = selected_config_value(&response, config_id).ok_or_else(|| {
            AcpEngineError::Protocol(format!(
                "config option {config_id} response omitted currentValue"
            ))
        })?;
        if actual != requested_value {
            return Err(AcpEngineError::Protocol(format!(
                "requested configOption {config_id}={requested_value}, Agent selected {actual}"
            )));
        }
        if config_id == "model" {
            if let Some(s) = actual.as_str() {
                current_model = Some(s.to_string());
            }
        } else if (is_effort_config_id(config_id)
            || detect_effort_option(&response).is_some_and(|(id, _)| id == config_id))
            && let Some(s) = actual.as_str()
        {
            current_effort = Some(s.to_string());
        }
    }

    let mut current_mode = created
        .pointer("/modes/currentModeId")
        .and_then(Value::as_str)
        .map(str::to_string);
    if let Some(requested_mode) = &config.mode {
        let response = call(
            "session/set_mode",
            json!({
                "sessionId": session_id,
                "modeId": requested_mode
            }),
        )?;
        if let Some(actual_mode) = response
            .pointer("/result/modeId")
            .or_else(|| response.pointer("/result/currentModeId"))
            .or_else(|| response.get("modeId"))
            .or_else(|| response.get("currentModeId"))
            .and_then(Value::as_str)
            && actual_mode != requested_mode
        {
            return Err(AcpEngineError::Protocol(format!(
                "requested mode {requested_mode}, Agent selected {actual_mode}"
            )));
        }
        current_mode = Some(requested_mode.clone());
    }

    Ok((current_model, current_effort, current_mode))
}

pub(crate) fn select_allow_permission_outcome(params: &Value) -> Value {
    if params.get("nonAutoApprovable").and_then(Value::as_bool) == Some(true) {
        return json!({ "outcome": "cancelled" });
    }
    let options = params
        .get("options")
        .or_else(|| params.pointer("/params/options"))
        .and_then(Value::as_array);
    let Some(options) = options else {
        return json!({ "outcome": "cancelled" });
    };

    fn option_id(option: &Value) -> Option<&str> {
        option
            .get("optionId")
            .or_else(|| option.get("id"))
            .and_then(Value::as_str)
    }
    let pick = options
        .iter()
        .find(|opt| {
            opt.get("kind").and_then(Value::as_str) == Some("allow_once")
                && option_id(opt).is_some()
        })
        .or_else(|| {
            options.iter().find(|opt| {
                opt.get("kind")
                    .and_then(Value::as_str)
                    .is_some_and(|kind| kind.starts_with("allow"))
                    && option_id(opt).is_some()
            })
        })
        .and_then(option_id);

    match pick {
        Some(id) => json!({ "outcome": "selected", "optionId": id }),
        None => json!({ "outcome": "cancelled" }),
    }
}

pub(crate) fn build_sidecar_reply(
    message: &Value,
    auto_approve: bool,
    handler: Option<&dyn AcpEnginePermissionHandler>,
    alloc_id: &mut dyn FnMut() -> u64,
) -> Option<Value> {
    let method = message.get("method").and_then(Value::as_str)?;
    let params = message.get("params")?;
    match method {
        "permission/request" => {
            let request_id = params.get("requestId").and_then(Value::as_str)?;
            let outcome = if let Some(handler) = handler {
                handler.handle(params)
            } else if auto_approve {
                select_allow_permission_outcome(params)
            } else {
                json!({ "outcome": "cancelled" })
            };
            Some(json!({
                "jsonrpc": "2.0",
                "id": alloc_id(),
                "method": "permission/respond",
                "params": {
                    "requestId": request_id,
                    "outcome": outcome
                }
            }))
        }
        "elicitation/request" => {
            let request_id = params.get("requestId").and_then(Value::as_str)?;
            Some(json!({
                "jsonrpc": "2.0",
                "id": alloc_id(),
                "method": "elicitation/respond",
                "params": {
                    "requestId": request_id,
                    "response": { "action": "cancel" }
                }
            }))
        }
        _ => None,
    }
}

pub(crate) struct TurnObserver {
    session_id: String,
    text: String,
    usage: Option<Value>,
    emitted_usage: bool,
    activity: Option<ActivitySink>,
    stream: Option<StreamSender>,
}

impl TurnObserver {
    pub(crate) fn new(
        session_id: String,
        activity: Option<ActivitySink>,
        stream: Option<StreamSender>,
    ) -> Self {
        record_activity(&activity, "turn_started", Some(session_id.clone()));
        emit_stream(&stream, StreamEvent::turn_started(Some(session_id.clone())));
        Self {
            session_id,
            text: String::new(),
            usage: None,
            emitted_usage: false,
            activity,
            stream,
        }
    }

    pub(crate) fn record_cancelled(&self) {
        record_activity(&self.activity, "cancelled", Some(self.session_id.clone()));
        emit_stream(
            &self.stream,
            StreamEvent::cancelled(Some(self.session_id.clone())),
        );
    }

    pub(crate) fn observe_message(&mut self, message: &Value) {
        let Some(method) = message.get("method").and_then(Value::as_str) else {
            return;
        };
        let params = &message["params"];
        if params.get("sessionId").and_then(Value::as_str) != Some(self.session_id.as_str()) {
            return;
        }
        match method {
            "session/update" => self.observe_session_update(params),
            "session/event" => self.observe_session_event(params),
            _ => {}
        }
    }

    fn observe_session_update(&mut self, params: &Value) {
        if params.pointer("/_meta/isReplay").and_then(Value::as_bool) == Some(true) {
            return;
        }
        let update = &params["update"];
        let kind = update.get("sessionUpdate").and_then(Value::as_str);
        match kind {
            Some("usage_update" | "context_usage") => {
                if let Some(usage) = extract_update_usage(update) {
                    emit_stream(
                        &self.stream,
                        StreamEvent::usage_json(Some(self.session_id.clone()), usage.to_string()),
                    );
                    self.emitted_usage = true;
                    self.usage = Some(usage);
                }
                record_activity_detail(
                    &self.activity,
                    "activity",
                    Some(self.session_id.clone()),
                    "usage_update",
                );
            }
            Some(msg_kind @ ("agent_message_chunk" | "agent_message")) => {
                if let Some(fragment) = extract_update_text(update) {
                    if msg_kind == "agent_message" {
                        self.text.clear();
                    }
                    self.text.push_str(fragment);
                    emit_stream(
                        &self.stream,
                        StreamEvent::text_delta(Some(self.session_id.clone()), fragment),
                    );
                }
                record_activity_detail(
                    &self.activity,
                    "activity",
                    Some(self.session_id.clone()),
                    "message_chunk",
                );
            }
            Some("agent_thought_chunk") => {
                if let Some(thought) = extract_update_text(update) {
                    emit_stream(
                        &self.stream,
                        StreamEvent::thought_delta(Some(self.session_id.clone()), thought),
                    );
                }
                record_activity_detail(
                    &self.activity,
                    "activity",
                    Some(self.session_id.clone()),
                    "thought",
                );
            }
            Some(tool_kind @ ("tool_call" | "tool_call_update")) => {
                let event_kind: &'static str = if tool_kind == "tool_call" {
                    "tool_call"
                } else {
                    "tool_call_update"
                };
                let detail = update
                    .get("title")
                    .and_then(Value::as_str)
                    .filter(|title| !title.is_empty())
                    .map(|title| format!("{tool_kind}: {title}"))
                    .unwrap_or_else(|| tool_kind.to_string());
                emit_stream(
                    &self.stream,
                    StreamEvent::tool_call(
                        Some(self.session_id.clone()),
                        event_kind,
                        detail.clone(),
                    ),
                );
                record_activity_detail(
                    &self.activity,
                    "activity",
                    Some(self.session_id.clone()),
                    detail,
                );
            }
            Some(other) => {
                emit_stream(
                    &self.stream,
                    StreamEvent::activity(Some(self.session_id.clone()), other),
                );
                record_activity_detail(
                    &self.activity,
                    "activity",
                    Some(self.session_id.clone()),
                    other,
                );
            }
            None => {
                emit_stream(
                    &self.stream,
                    StreamEvent::activity(Some(self.session_id.clone()), ""),
                );
                record_activity(&self.activity, "activity", Some(self.session_id.clone()));
            }
        }
    }

    fn observe_session_event(&mut self, params: &Value) {
        if params.get("isReplay").and_then(Value::as_bool) == Some(true) {
            return;
        }
        match params.get("type").and_then(Value::as_str) {
            Some("context_usage") if self.usage.is_none() => {
                if let Some(usage) = extract_context_usage_event(params) {
                    if !self.emitted_usage {
                        emit_stream(
                            &self.stream,
                            StreamEvent::usage_json(
                                Some(self.session_id.clone()),
                                usage.to_string(),
                            ),
                        );
                        self.emitted_usage = true;
                    }
                    self.usage = Some(usage);
                }
            }
            Some("provider_notice") => {
                let detail = params
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or("provider_notice");
                emit_stream(
                    &self.stream,
                    StreamEvent::activity(Some(self.session_id.clone()), detail),
                );
                record_activity_detail(
                    &self.activity,
                    "activity",
                    Some(self.session_id.clone()),
                    detail,
                );
            }
            _ => {}
        }
    }

    pub(crate) fn into_response(
        self,
        rpc_result: &Value,
    ) -> Result<AcpEngineResponse, AcpEngineError> {
        let inner = rpc_result
            .get("result")
            .filter(|v| v.is_object())
            .unwrap_or(rpc_result);
        record_activity(&self.activity, "turn_ended", Some(self.session_id.clone()));
        if self.text.is_empty() {
            return Err(AcpEngineError::NoOutput);
        }
        let stop_reason = inner
            .get("stopReason")
            .and_then(Value::as_str)
            .unwrap_or("unknown")
            .to_string();
        let result_usage = inner.get("usage").filter(|value| !value.is_null()).cloned();
        if let Some(usage) = &result_usage
            && !self.emitted_usage
        {
            emit_stream(
                &self.stream,
                StreamEvent::usage_json(Some(self.session_id.clone()), usage.to_string()),
            );
        }
        let usage = result_usage.or(self.usage);
        emit_stream(
            &self.stream,
            StreamEvent::turn_ended(Some(self.session_id), Some(stop_reason.clone())),
        );
        Ok(AcpEngineResponse {
            text: self.text,
            stop_reason,
            usage,
        })
    }
}

fn extract_update_text(update: &Value) -> Option<&str> {
    update
        .pointer("/content/text")
        .and_then(Value::as_str)
        .or_else(|| {
            update
                .pointer("/message/content/text")
                .and_then(Value::as_str)
        })
}

fn extract_update_usage(update: &Value) -> Option<Value> {
    if let Some(usage) = update.get("usage").filter(|value| !value.is_null()) {
        return Some(usage.clone());
    }
    let object = update.as_object()?;
    let mut map = Map::new();
    for (key, value) in object {
        if key != "sessionUpdate" && !value.is_null() {
            map.insert(key.clone(), value.clone());
        }
    }
    if map.is_empty() {
        None
    } else {
        Some(Value::Object(map))
    }
}

fn extract_context_usage_event(params: &Value) -> Option<Value> {
    let mut map = Map::new();
    for key in [
        "usedTokens",
        "maxTokens",
        "inputTokens",
        "outputTokens",
        "cachedReadTokens",
        "cachedWriteTokens",
        "costUsd",
    ] {
        if let Some(val) = params.get(key).filter(|v| !v.is_null()) {
            map.insert(key.to_string(), val.clone());
        }
    }
    if map.is_empty() {
        None
    } else {
        Some(Value::Object(map))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_prompt_params_handles_text_and_multiblock() {
        let timeout = Duration::from_secs(12);
        let text_params =
            build_prompt_params("s-1", &[json!({"type": "text", "text": "hello"})], timeout);
        assert_eq!(text_params["sessionId"], "s-1");
        assert_eq!(text_params["promptText"], "hello");
        assert_eq!(text_params["maxDurationMs"], 12_000);
        assert!(text_params.get("blocks").is_none());

        let multi_params = build_prompt_params(
            "s-1",
            &[
                json!({"type": "text", "text": "look"}),
                json!({"type": "image", "mimeType": "image/png", "data": "QUJD"}),
            ],
            timeout,
        );
        assert_eq!(multi_params["promptText"], "");
        assert_eq!(multi_params["blocks"].as_array().unwrap().len(), 2);
    }

    #[test]
    fn turn_observer_unwraps_sidecar_prompt_result_wrapper() {
        let mut observer = TurnObserver::new("s-1".into(), None, None);
        observer.observe_message(&json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": "s-1",
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "content": { "type": "text", "text": "hi" }
                }
            }
        }));
        let response = observer
            .into_response(&json!({
                "result": {
                    "stopReason": "end_turn",
                    "usage": { "totalTokens": 7 }
                }
            }))
            .unwrap();
        assert_eq!(response.text, "hi");
        assert_eq!(response.stop_reason, "end_turn");
        assert_eq!(response.usage, Some(json!({ "totalTokens": 7 })));
    }
}
