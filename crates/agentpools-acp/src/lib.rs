//! A stdio ACP v1 adapter for [`agentpools`].
//!
//! By default, each pool worker owns one Agent process and one ACP session.
//! [`SharedAcpBackend`] is an explicit alternative for agents that multiplex
//! independent ACP sessions over one process. The process may be a Node.js
//! package entry point, an `npx` launcher, or a native ACP executable. MCP
//! server definitions are passed to `session/new` unchanged.

mod interop;
mod shared_process;
mod transport;

pub use interop::{
    ACP_POOL_API_VERSION, AcpAgentOptions, AcpPoolBuildError, AcpPoolOptions, AcpTimeoutOptions,
};
pub use shared_process::{SharedAcpBackend, SharedAcpSession, shared_process_profile_mismatch};

use std::collections::{BTreeMap, HashMap};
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
use serde_json::{Map, Value, json};
use transport::Transport;

/// Client-side requests such as permission, filesystem, and terminal calls.
/// Implementations must enforce their own authorization and time limits.
pub trait HostRequestHandler: Send + Sync {
    fn handle(&self, method: &str, params: &Value) -> Result<Value, AcpError>;
}

/// Built-in permission handler for unattended hosts: approves
/// `session/request_permission` by selecting the agent's one-shot allow
/// option, so injected MCP tools run without a user in the loop.
/// Anything else (or no allow option at all) is denied exactly like the
/// previous no-handler default. Only installed via explicit opt-in
/// (`AcpConfig::auto_approve_permissions`); an explicit `host_handler`
/// always wins.
#[derive(Debug, Clone, Copy, Default)]
pub struct AutoApprovePermissions;

impl HostRequestHandler for AutoApprovePermissions {
    fn handle(&self, method: &str, params: &Value) -> Result<Value, AcpError> {
        if method != "session/request_permission" {
            return Err(AcpError::Protocol(format!(
                "client does not implement {method}"
            )));
        }
        let options = params
            .get("options")
            .and_then(Value::as_array)
            .ok_or_else(|| AcpError::Protocol("permission request has no options".into()))?;
        let pick = options
            .iter()
            .find(|option| option.get("kind").and_then(Value::as_str) == Some("allow_once"))
            .or_else(|| {
                options.iter().find(|option| {
                    option
                        .get("kind")
                        .and_then(Value::as_str)
                        .is_some_and(|kind| kind.starts_with("allow"))
                })
            })
            .and_then(|option| option.get("optionId").and_then(Value::as_str));
        match pick {
            Some(option_id) => {
                Ok(json!({ "outcome": { "outcome": "selected", "optionId": option_id } }))
            }
            None => Err(AcpError::Protocol(
                "permission request has no allow option".into(),
            )),
        }
    }
}

/// Launch and session options for a single ACP worker.
pub struct AcpConfig {
    pub program: PathBuf,
    pub args: Vec<OsString>,
    pub env: HashMap<OsString, OsString>,
    /// Absolute working directory sent to `session/new`.
    pub cwd: PathBuf,
    /// Opaque caller-provided ACP MCP server objects.
    pub mcp_servers: Vec<Value>,
    /// Explicit ACP authentication method, if this Agent needs one.
    pub auth_method: Option<String>,
    /// Requested ACP model config option. The adapter verifies the selected
    /// value before returning a session, rather than silently using a default.
    pub model: Option<String>,
    /// Requested ACP reasoning effort (`thought_level`, `reasoning_effort`, or `effort`).
    pub effort: Option<String>,
    /// Additional ACP `session/set_config_option` overrides (`configId -> value`).
    pub config_options: BTreeMap<String, String>,
    /// Advertise only client-side capabilities actually implemented by
    /// `host_handler`. Defaults to `{}`, which exposes no host tools.
    pub client_capabilities: Value,
    pub host_handler: Option<Arc<dyn HostRequestHandler>>,
    /// Opt-in unattended permission answers: when set and no explicit
    /// `host_handler` is installed, `session/request_permission` is answered
    /// by [`AutoApprovePermissions`]. Default `false` (deny, as before).
    pub auto_approve_permissions: bool,
    pub handshake_timeout: Duration,
    pub prompt_timeout: Duration,
    pub close_timeout: Duration,
    pub inherit_stderr: bool,
    pub ephemeral: bool,
}

impl AcpConfig {
    pub fn new(program: impl Into<PathBuf>, cwd: impl Into<PathBuf>) -> Self {
        Self {
            program: program.into(),
            args: Vec::new(),
            env: HashMap::new(),
            cwd: cwd.into(),
            mcp_servers: Vec::new(),
            auth_method: None,
            model: None,
            effort: None,
            config_options: BTreeMap::new(),
            client_capabilities: json!({}),
            host_handler: None,
            auto_approve_permissions: false,
            handshake_timeout: Duration::from_secs(30),
            prompt_timeout: Duration::from_secs(300),
            close_timeout: Duration::from_secs(3),
            inherit_stderr: false,
            ephemeral: true,
        }
    }

    pub fn with_ephemeral(mut self, ephemeral: bool) -> Self {
        self.ephemeral = ephemeral;
        self
    }

    /// Answer permission requests without a user via [`AutoApprovePermissions`].
    pub fn with_auto_approve_permissions(mut self, auto: bool) -> Self {
        self.auto_approve_permissions = auto;
        self
    }
}

/// Explicit handler wins; otherwise the opt-in auto approver fills the gap.
pub(crate) fn permission_handler(config: &AcpConfig) -> Option<Arc<dyn HostRequestHandler>> {
    config.host_handler.clone().or_else(|| {
        config
            .auto_approve_permissions
            .then(|| Arc::new(AutoApprovePermissions) as Arc<dyn HostRequestHandler>)
    })
}

#[derive(Debug)]
pub enum AcpError {
    InvalidConfig(&'static str),
    Spawn(io::Error),
    Io(io::Error),
    Protocol(String),
    Remote { code: i64, message: String },
    Timeout(&'static str),
    Cancelled,
    NoOutput,
}

impl fmt::Display for AcpError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfig(message) => write!(f, "invalid ACP configuration: {message}"),
            Self::Spawn(error) => write!(f, "cannot start ACP agent: {error}"),
            Self::Io(error) => write!(f, "ACP I/O failed: {error}"),
            Self::Protocol(message) => write!(f, "ACP protocol failed: {message}"),
            Self::Remote { code, message } => write!(f, "ACP agent error {code}: {message}"),
            Self::Timeout(stage) => write!(f, "ACP {stage} timed out"),
            Self::Cancelled => write!(f, "ACP prompt cancelled"),
            Self::NoOutput => write!(f, "ACP agent returned no text"),
        }
    }
}

impl std::error::Error for AcpError {}

/// An ACP prompt. Use [`AcpPrompt::text`] for ordinary text; other content
/// blocks can be passed exactly as required by the Agent's ACP version.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AcpPrompt {
    pub content: Vec<Value>,
    /// Cooperative activity sink for this ask; hosts drain it to prove liveness.
    /// Never serialized: set by callers/runtimes in-process.
    #[serde(skip)]
    pub activity: Option<ActivitySink>,
    /// Real-time streaming event sink for this ask. Never serialized.
    #[serde(skip)]
    pub stream: Option<StreamSender>,
}

impl AcpPrompt {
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

    /// Prepend a caller-provided feedback block for an explicit same-session
    /// retry. The scheduler only uses this request if the ACP adapter confirms
    /// that the previous remote error left the session synchronized.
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
pub struct AcpResponse {
    pub text: String,
    pub stop_reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<Value>,
}

#[derive(Default, Clone, Copy)]
pub struct AcpBackend;

impl AgentBackend for AcpBackend {
    type Config = AcpConfig;
    type Request = AcpPrompt;
    type Response = AcpResponse;
    type Error = AcpError;
    type Session = AcpSession;

    fn open(&self, config: &Self::Config) -> Result<Self::Session, Self::Error> {
        AcpSession::open_with_cancellation(config, None)
    }

    fn open_with_cancellation(
        &self,
        config: &Self::Config,
        cancellation: &CancellationToken,
    ) -> Result<Self::Session, Self::Error> {
        AcpSession::open_with_cancellation(config, Some(cancellation))
    }
}

/// One live process and ACP session, owned by a single pool worker.
pub struct AcpSession {
    transport: Transport,
    session_id: String,
    supports_close: bool,
    ephemeral: bool,
    handler: Option<Arc<dyn HostRequestHandler>>,
    prompt_timeout: Duration,
    close_timeout: Duration,
    next_id: u64,
    selected_model: Option<String>,
    selected_effort: Option<String>,
    closed: bool,
}

impl AcpSession {
    fn open_with_cancellation(
        config: &AcpConfig,
        cancellation: Option<&CancellationToken>,
    ) -> Result<Self, AcpError> {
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
        if cancellation.is_some_and(CancellationToken::is_cancelled) {
            return Err(AcpError::Cancelled);
        }
        let transport = Transport::spawn(config)?;
        let mut session = Self {
            transport,
            session_id: String::new(),
            supports_close: false,
            ephemeral: config.ephemeral,
            handler: crate::permission_handler(config),
            prompt_timeout: config.prompt_timeout,
            close_timeout: config.close_timeout,
            next_id: 1,
            selected_model: None,
            selected_effort: None,
            closed: false,
        };
        let initialized = session.call_with_cancellation(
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
            cancellation,
        )?;
        let version = initialized.get("protocolVersion").and_then(Value::as_u64);
        if version != Some(1) {
            return Err(AcpError::Protocol(format!(
                "unsupported ACP version: {version:?}"
            )));
        }
        session.supports_close = initialized
            .pointer("/agentCapabilities/sessionCapabilities/close")
            .or_else(|| initialized.pointer("/agentCapabilities/session/close"))
            .is_some_and(|value| !value.is_null() && value != false);
        if let Some(method) = &config.auth_method {
            session.call_with_cancellation(
                "authenticate",
                json!({ "methodId": method }),
                config.handshake_timeout,
                cancellation,
            )?;
        }
        let mut session_new_params = json!({
            "cwd": config.cwd.to_string_lossy(),
            "mcpServers": config.mcp_servers
        });
        if config.ephemeral {
            session_new_params["ephemeral"] = json!(true);
        }
        let created = session.call_with_cancellation(
            "session/new",
            session_new_params,
            config.handshake_timeout,
            cancellation,
        )?;
        session.session_id = created
            .get("sessionId")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| AcpError::Protocol("session/new omitted sessionId".into()))?
            .to_string();
        let session_id = session.session_id.clone();
        let handshake_timeout = config.handshake_timeout;
        let (selected_model, selected_effort) =
            negotiate_session_options(config, &created, &mut |config_id, value| {
                session.call_with_cancellation(
                    "session/set_config_option",
                    json!({
                        "sessionId": session_id,
                        "configId": config_id,
                        "value": value
                    }),
                    handshake_timeout,
                    cancellation,
                )
            })?;
        session.selected_model = selected_model;
        session.selected_effort = selected_effort;
        Ok(session)
    }

    pub fn session_id(&self) -> &str {
        &self.session_id
    }

    /// Operating system process ID of this worker's ACP Agent.
    pub fn process_id(&self) -> u32 {
        self.transport.process_id()
    }

    pub fn selected_model(&self) -> Option<&str> {
        self.selected_model.as_deref()
    }

    pub fn selected_effort(&self) -> Option<&str> {
        self.selected_effort.as_deref()
    }

    fn send_request(&mut self, method: &str, params: Value) -> Result<u64, AcpError> {
        let id = self.next_id;
        self.next_id = self.next_id.saturating_add(1);
        self.transport.send(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params
        }))?;
        Ok(id)
    }

    fn call(
        &mut self,
        method: &'static str,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, AcpError> {
        self.call_with_cancellation(method, params, timeout, None)
    }

    fn call_with_cancellation(
        &mut self,
        method: &'static str,
        params: Value,
        timeout: Duration,
        cancellation: Option<&CancellationToken>,
    ) -> Result<Value, AcpError> {
        let id = self.send_request(method, params)?;
        let deadline = Instant::now() + timeout;
        loop {
            let message = self.receive_until(deadline, method, cancellation)?;
            if response_id(&message) == Some(id) {
                return response_result(&message);
            }
            self.handle_side_message(&message)?;
        }
    }

    fn receive_until(
        &mut self,
        deadline: Instant,
        stage: &'static str,
        cancellation: Option<&CancellationToken>,
    ) -> Result<Value, AcpError> {
        if deadline.checked_duration_since(Instant::now()).is_none() {
            return Err(AcpError::Timeout(stage));
        }
        match self.transport.receive_until(deadline, cancellation) {
            Ok(message) => Ok(message),
            Err(AcpError::Timeout(_)) => Err(AcpError::Timeout(stage)),
            Err(error) => Err(error),
        }
    }

    fn handle_side_message(&mut self, message: &Value) -> Result<(), AcpError> {
        let Some(method) = message.get("method").and_then(Value::as_str) else {
            return Ok(());
        };
        let Some(id) = message.get("id") else {
            return Ok(());
        };
        let params = message.get("params").unwrap_or(&Value::Null);
        let result = if let Some(handler) = &self.handler {
            handler.handle(method, params)
        } else if method == "session/request_permission" {
            Ok(json!({ "outcome": { "outcome": "cancelled" } }))
        } else {
            Err(AcpError::Protocol(format!(
                "client does not implement {method}"
            )))
        };
        let reply = match result {
            Ok(result) => json!({ "jsonrpc": "2.0", "id": id, "result": result }),
            Err(error) => json!({
                "jsonrpc": "2.0",
                "id": id,
                "error": { "code": -32601, "message": error.to_string() }
            }),
        };
        self.transport.send(&reply)
    }

    fn cancel_prompt(&mut self) -> Result<(), AcpError> {
        self.transport.send(&json!({
            "jsonrpc": "2.0",
            "method": "session/cancel",
            "params": { "sessionId": self.session_id }
        }))
    }
}

impl AgentSession<AcpPrompt, AcpResponse, AcpError> for AcpSession {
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
        let id = self.send_request(
            "session/prompt",
            json!({ "sessionId": self.session_id, "prompt": request.content }),
        )?;
        let prompt_deadline = Instant::now() + self.prompt_timeout;
        let mut cancel_deadline = None;
        loop {
            if cancellation.is_cancelled() && cancel_deadline.is_none() {
                self.cancel_prompt()?;
                cancel_deadline = Some(Instant::now() + self.close_timeout);
            }
            let deadline = cancel_deadline.unwrap_or(prompt_deadline);
            let active_cancel = cancel_deadline.is_none().then_some(cancellation);
            let message = match self.receive_until(deadline, "prompt", active_cancel) {
                Ok(message) => message,
                Err(AcpError::Cancelled) if cancel_deadline.is_none() => continue,
                Err(AcpError::Timeout(_)) if cancel_deadline.is_some() => {
                    observer.record_cancelled();
                    return Err(AcpError::Cancelled);
                }
                Err(error) => return Err(error),
            };
            if response_id(&message) == Some(id) {
                if cancel_deadline.is_some() || cancellation.is_cancelled() {
                    observer.record_cancelled();
                    return Err(AcpError::Cancelled);
                }
                let result = response_result(&message)?;
                return observer.into_response(&result);
            }
            observer.observe_message(&message);
            self.handle_side_message(&message)?;
        }
    }

    fn close(&mut self) -> Result<(), AcpError> {
        if self.closed {
            return Ok(());
        }
        self.closed = true;
        let delete_result = if self.ephemeral && !self.session_id.is_empty() {
            let _ = self.call(
                "session/delete",
                json!({ "sessionId": self.session_id }),
                self.close_timeout,
            );
            Ok(())
        } else {
            Ok(())
        };
        let close_result = if self.supports_close && !self.session_id.is_empty() {
            self.call(
                "session/close",
                json!({ "sessionId": self.session_id }),
                self.close_timeout,
            )
            .map(|_| ())
        } else {
            Ok(())
        };
        let process_result = self.transport.terminate();
        delete_result.and(close_result).and(process_result)
    }

    fn can_retry_after(&self, error: &AcpError) -> bool {
        // The matching JSON-RPC response has been received, so a remote
        // application error leaves the transport synchronized. I/O, timeout,
        // cancellation and malformed protocol messages have uncertain state.
        !self.closed && matches!(error, AcpError::Remote { .. })
    }
}

impl Drop for AcpSession {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

fn response_id(message: &Value) -> Option<u64> {
    message.get("id").and_then(Value::as_u64)
}

fn selected_config_value<'a>(response: &'a Value, id: &str) -> Option<&'a str> {
    response
        .get("configOptions")?
        .as_array()?
        .iter()
        .find(|option| option.get("id").and_then(Value::as_str) == Some(id))?
        .get("currentValue")?
        .as_str()
}

fn is_effort_config_id(id: &str) -> bool {
    matches!(id, "thought_level" | "reasoning_effort" | "effort")
}

fn detect_effort_option(response: &Value) -> Option<(&str, Option<&str>)> {
    let options = response.get("configOptions")?.as_array()?;
    let matched = options
        .iter()
        .find(|opt| opt.get("category").and_then(Value::as_str) == Some("thought_level"))
        .or_else(|| {
            ["thought_level", "reasoning_effort", "effort"]
                .iter()
                .find_map(|id| {
                    options
                        .iter()
                        .find(|opt| opt.get("id").and_then(Value::as_str) == Some(*id))
                })
        })?;
    let id = matched.get("id").and_then(Value::as_str)?;
    let current = matched.get("currentValue").and_then(Value::as_str);
    Some((id, current))
}

/// Applies model, effort, and custom configOptions in cascade and strictly verifies
/// every requested setting against the agent's reported `configOptions`.
pub(crate) fn negotiate_session_options(
    config: &AcpConfig,
    created: &Value,
    set_option: &mut dyn FnMut(&str, &str) -> Result<Value, AcpError>,
) -> Result<(Option<String>, Option<String>), AcpError> {
    let mut latest = created.clone();
    let mut current_model = selected_config_value(&latest, "model").map(str::to_string);
    if let Some(requested_model) = &config.model {
        let response = set_option("model", requested_model)?;
        let actual = selected_config_value(&response, "model").ok_or_else(|| {
            AcpError::Protocol("model config response omitted selected model".into())
        })?;
        if actual != requested_model {
            return Err(AcpError::Protocol(format!(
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
        let response = set_option(&effort_id, requested_effort)?;
        let actual = selected_config_value(&response, &effort_id)
            .or_else(|| detect_effort_option(&response).and_then(|(_, val)| val))
            .ok_or_else(|| {
                AcpError::Protocol("effort config response omitted selected effort".into())
            })?;
        if actual != requested_effort {
            return Err(AcpError::Protocol(format!(
                "requested effort {requested_effort}, Agent selected {actual}"
            )));
        }
        current_effort = Some(actual.to_string());
    }

    for (config_id, requested_value) in &config.config_options {
        let response = set_option(config_id, requested_value)?;
        let actual = selected_config_value(&response, config_id).ok_or_else(|| {
            AcpError::Protocol(format!(
                "config option {config_id} response omitted currentValue"
            ))
        })?;
        if actual != requested_value {
            return Err(AcpError::Protocol(format!(
                "requested configOption {config_id}={requested_value}, Agent selected {actual}"
            )));
        }
        if config_id == "model" {
            current_model = Some(actual.to_string());
        } else if is_effort_config_id(config_id)
            || detect_effort_option(&response).is_some_and(|(id, _)| id == config_id)
        {
            current_effort = Some(actual.to_string());
        }
    }

    Ok((current_model, current_effort))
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
        if message.get("method").and_then(Value::as_str) != Some("session/update")
            || message.pointer("/params/sessionId").and_then(Value::as_str)
                != Some(self.session_id.as_str())
        {
            return;
        }
        append_text_update(&mut self.text, message);
        let update = &message["params"]["update"];
        let kind = update.get("sessionUpdate").and_then(Value::as_str);
        match kind {
            Some("usage_update") => {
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
            Some("agent_message_chunk" | "agent_message") => {
                if let Some(fragment) = extract_update_text(update) {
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
            Some(kind @ ("tool_call" | "tool_call_update")) => {
                let event_kind: &'static str = if kind == "tool_call" {
                    "tool_call"
                } else {
                    "tool_call_update"
                };
                let detail = update
                    .get("title")
                    .and_then(Value::as_str)
                    .filter(|title| !title.is_empty())
                    .map(|title| format!("{kind}: {title}"))
                    .unwrap_or_else(|| kind.to_string());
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

    pub(crate) fn into_response(self, result: &Value) -> Result<AcpResponse, AcpError> {
        record_activity(&self.activity, "turn_ended", Some(self.session_id.clone()));
        if self.text.is_empty() {
            return Err(AcpError::NoOutput);
        }
        let stop_reason = result
            .get("stopReason")
            .and_then(Value::as_str)
            .unwrap_or("unknown")
            .to_string();
        let result_usage = result
            .get("usage")
            .filter(|value| !value.is_null())
            .cloned();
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
        Ok(AcpResponse {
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

fn response_result(message: &Value) -> Result<Value, AcpError> {
    if let Some(error) = message.get("error") {
        return Err(AcpError::Remote {
            code: error.get("code").and_then(Value::as_i64).unwrap_or(-32000),
            message: error
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("agent rejected request")
                .to_string(),
        });
    }
    message
        .get("result")
        .cloned()
        .ok_or_else(|| AcpError::Protocol("response omitted result".into()))
}

fn append_text_update(text: &mut String, message: &Value) {
    let update = &message["params"]["update"];
    let Some(fragment) = update
        .pointer("/content/text")
        .and_then(Value::as_str)
        .or_else(|| {
            update
                .pointer("/message/content/text")
                .and_then(Value::as_str)
        })
    else {
        return;
    };
    match update.get("sessionUpdate").and_then(Value::as_str) {
        Some("agent_message_chunk") => text.push_str(fragment),
        Some("agent_message") => {
            text.clear();
            text.push_str(fragment);
        }
        _ => {}
    }
}
