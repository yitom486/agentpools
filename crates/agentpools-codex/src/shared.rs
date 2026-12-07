//! Multiplexed Codex app-server backend that shares one process across sessions.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use agentpools::{AgentBackend, AgentSession, CancellationToken, StreamEvent, emit_stream};
use agentpools_transport::{
    NotifyReceiver, NotifyRecvError, ProcessConfig, SharedIncoming, SharedJsonProcess,
};
use serde_json::{Value, json};

use crate::{CodexConfig, CodexError, CodexPrompt, CodexResponse, CodexTurnObserver};

/// Opt-in Codex backend that multiplexes independent sessions over a single
/// `codex app-server` process. Each session owns its own `threadId`.
#[derive(Clone, Default)]
pub struct SharedCodexBackend {
    manager: Arc<SharedCodexManager>,
}

impl SharedCodexBackend {
    pub fn new() -> Self {
        Self::default()
    }
}

impl AgentBackend for SharedCodexBackend {
    type Config = CodexConfig;
    type Request = CodexPrompt;
    type Response = CodexResponse;
    type Error = CodexError;
    type Session = SharedCodexSession;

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
struct SharedCodexManager {
    state: Mutex<SharedManagerState>,
}

#[derive(Default)]
struct SharedManagerState {
    signature: Option<ProcessSignature>,
    process: Option<SharedCodexProcess>,
}

#[derive(Clone, PartialEq, Eq)]
struct ProcessSignature {
    program: PathBuf,
    args: Vec<String>,
    env: BTreeMap<String, String>,
    inherit_stderr: bool,
}

impl ProcessSignature {
    fn from_config(config: &CodexConfig) -> Self {
        Self {
            program: config.program.clone(),
            args: config.args.clone(),
            env: config.env.clone(),
            inherit_stderr: config.inherit_stderr,
        }
    }
}

impl SharedCodexManager {
    fn open(
        &self,
        config: &CodexConfig,
        open_cancellation: Option<&CancellationToken>,
    ) -> Result<SharedCodexSession, CodexError> {
        if !config.cwd.is_absolute() {
            return Err(CodexError::InvalidConfig("cwd must be absolute"));
        }
        if open_cancellation.is_some_and(CancellationToken::is_cancelled) {
            return Err(CodexError::Cancelled);
        }
        let signature = ProcessSignature::from_config(config);
        let process = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(existing) = &state.signature
                && existing != &signature
            {
                return Err(CodexError::InvalidConfig(
                    "shared Codex sessions must use the same process binary, args, and environment",
                ));
            }

            if let Some(process) = &state.process
                && process.is_alive()
            {
                process.clone()
            } else {
                state.process = None;
                let process = SharedCodexProcess::spawn(config, open_cancellation)?;
                state.signature = Some(signature);
                state.process = Some(process.clone());
                process
            }
        };

        let mut params = json!({
            "cwd": config.cwd.to_string_lossy(),
            "approvalPolicy": config.approval_policy,
            "ephemeral": config.ephemeral,
        });
        if let Some(model) = &config.model {
            params["model"] = json!(model);
        }
        if let Some(sandbox) = &config.sandbox {
            params["sandbox"] = json!(sandbox);
        }
        if let Some(mcp) = &config.mcp_servers {
            params["config"] = json!({ "mcp_servers": mcp });
        }

        let created = process.call(
            "thread/start",
            params,
            config.handshake_timeout,
            "thread/start",
            open_cancellation,
        )?;
        let thread_id = created
            .pointer("/thread/id")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
            .ok_or_else(|| CodexError::Protocol("thread/start omitted thread id".into()))?
            .to_string();

        let events = process.register_session(&thread_id)?;

        Ok(SharedCodexSession {
            process,
            thread_id,
            events,
            ephemeral: config.ephemeral,
            prompt_timeout: config.prompt_timeout,
            close_timeout: config.close_timeout,
            closed: false,
            effort: config.effort.clone(),
        })
    }
}

/// A session running on a shared `codex app-server` process.
///
/// Closing it deletes the thread (if `ephemeral: true`) and frees the `threadId`;
/// the shared process stays alive for other workers.
pub struct SharedCodexSession {
    process: SharedCodexProcess,
    thread_id: String,
    events: NotifyReceiver<SharedIncoming>,
    ephemeral: bool,
    prompt_timeout: Duration,
    close_timeout: Duration,
    closed: bool,
    effort: Option<String>,
}

impl SharedCodexSession {
    pub fn thread_id(&self) -> &str {
        &self.thread_id
    }

    pub fn process_id(&self) -> u32 {
        self.process.process_id()
    }
}

impl AgentSession<CodexPrompt, CodexResponse, CodexError> for SharedCodexSession {
    fn run(
        &mut self,
        request: CodexPrompt,
        cancellation: &CancellationToken,
    ) -> Result<CodexResponse, CodexError> {
        if self.closed {
            return Err(CodexError::Protocol("session already closed".into()));
        }
        if cancellation.is_cancelled() {
            emit_stream(&request.stream, StreamEvent::cancelled(None));
            return Err(CodexError::Cancelled);
        }
        let text = request.extract_text()?;
        let activity = request.activity;
        let stream = request.stream;

        let mut turn_params = json!({
            "threadId": self.thread_id,
            "input": [{"type": "text", "text": text}]
        });
        if let Some(effort) = &self.effort {
            turn_params["effort"] = json!(effort);
        }
        let start_res = match self.process.call(
            "turn/start",
            turn_params,
            self.prompt_timeout,
            "turn/start",
            Some(cancellation),
        ) {
            Ok(result) => result,
            Err(CodexError::Cancelled) => {
                emit_stream(&stream, StreamEvent::cancelled(None));
                return Err(CodexError::Cancelled);
            }
            Err(error) => return Err(error),
        };
        let turn_id = start_res
            .pointer("/turn/id")
            .and_then(Value::as_str)
            .ok_or_else(|| CodexError::Protocol("turn/start returned no turn id".into()))?
            .to_owned();
        let mut observer = CodexTurnObserver::new(turn_id.clone(), activity, stream);
        let mut cancel_sent = false;
        let deadline = Instant::now() + self.prompt_timeout;

        loop {
            if cancellation.is_cancelled() && !cancel_sent {
                let _ = self.process.call(
                    "turn/interrupt",
                    json!({
                        "threadId": self.thread_id,
                        "turnId": turn_id
                    }),
                    self.close_timeout,
                    "turn/interrupt",
                    None,
                );
                observer.record_cancelled();
                cancel_sent = true;
            }

            if deadline.checked_duration_since(Instant::now()).is_none() {
                return Err(CodexError::Timeout("turn"));
            }
            let wait_deadline = if cancel_sent {
                deadline.min(Instant::now() + self.close_timeout.min(Duration::from_millis(50)))
            } else {
                deadline
            };

            let event = match self
                .events
                .recv_until(wait_deadline, (!cancel_sent).then_some(cancellation))
            {
                Ok(Ok(event)) => event,
                Ok(Err(err)) => return Err(CodexError::Protocol(err)),
                Err(NotifyRecvError::Cancelled) => continue,
                Err(NotifyRecvError::Timeout) => {
                    if cancel_sent {
                        return Err(CodexError::Cancelled);
                    }
                    return Err(CodexError::Timeout("turn"));
                }
                Err(NotifyRecvError::Disconnected) => {
                    return Err(CodexError::Protocol("Codex router closed".into()));
                }
            };

            if let Some(outcome) = observer.observe_event(&event) {
                return outcome;
            }
        }
    }

    fn close(&mut self) -> Result<(), CodexError> {
        if self.closed {
            return Ok(());
        }
        self.closed = true;
        let mut result = Ok(());
        if self.ephemeral && !self.thread_id.is_empty() {
            // Best-effort ephemeral cleanup, same bound as the standalone
            // session: a busy server must not stall teardown/cancellation.
            let delete_res = self.process.call(
                "thread/delete",
                json!({
                    "threadId": self.thread_id
                }),
                self.close_timeout.min(Duration::from_secs(1)),
                "thread/delete",
                None,
            );
            // Ephemeral threads are never persisted server-side, so there is
            // nothing to delete; any other delete failure still counts.
            if let Err(e) = delete_res
                && !e.to_string().contains("not persisted")
            {
                result = Err(e);
            }
        }
        self.process.unregister_session(&self.thread_id);
        result
    }

    fn can_retry_after(&self, error: &CodexError) -> bool {
        !self.closed && matches!(error, CodexError::Remote(_) | CodexError::UnsupportedPrompt)
    }
}

impl Drop for SharedCodexSession {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

#[derive(Clone)]
struct SharedCodexProcess(Arc<SharedJsonProcess>);

fn codex_route_key(message: &Value) -> Option<&str> {
    message
        .pointer("/params/threadId")
        .or_else(|| message.pointer("/params/turn/threadId"))
        .or_else(|| message.pointer("/params/item/threadId"))
        .and_then(Value::as_str)
}

impl SharedCodexProcess {
    fn spawn(
        config: &CodexConfig,
        open_cancellation: Option<&CancellationToken>,
    ) -> Result<Self, CodexError> {
        let mut process_config = ProcessConfig::new(&config.program, &config.cwd);
        process_config.args = config.args.iter().map(Into::into).collect();
        process_config.env = config
            .env
            .iter()
            .map(|(k, v)| (k.into(), v.into()))
            .collect();
        process_config.inherit_stderr = config.inherit_stderr;

        let inner = SharedJsonProcess::spawn(
            &process_config,
            "agentpools-codex-shared-reader",
            codex_route_key,
            None,
        )?;
        let process = Self(inner);

        // Perform initialization
        let _ = process.call(
            "initialize",
            json!({
                "clientInfo": {
                    "name": "agentpools-codex-shared",
                    "title": "agentpools-codex-shared",
                    "version": env!("CARGO_PKG_VERSION")
                }
            }),
            config.handshake_timeout,
            "initialize",
            open_cancellation,
        )?;
        process.send(&json!({"method": "initialized", "params": {}}))?;

        Ok(process)
    }

    fn process_id(&self) -> u32 {
        self.0.process_id()
    }

    fn is_alive(&self) -> bool {
        self.0.is_alive()
    }

    fn register_session(
        &self,
        thread_id: &str,
    ) -> Result<NotifyReceiver<SharedIncoming>, CodexError> {
        self.0.register_session(thread_id).map_err(CodexError::from)
    }

    fn unregister_session(&self, thread_id: &str) {
        self.0.unregister_session(thread_id);
    }

    fn send(&self, message: &Value) -> Result<(), CodexError> {
        self.0.send(message).map_err(CodexError::from)
    }

    fn call(
        &self,
        method: &'static str,
        params: Value,
        timeout: Duration,
        stage: &'static str,
        cancellation: Option<&CancellationToken>,
    ) -> Result<Value, CodexError> {
        let (id, pending) = self.0.begin_request();
        self.send(&json!({
            "id": id,
            "method": method,
            "params": params
        }))?;

        match pending.recv_until(Instant::now() + timeout, cancellation) {
            Ok(Ok(message)) => {
                if let Some(error) = message.get("error") {
                    let msg = error
                        .get("message")
                        .and_then(Value::as_str)
                        .unwrap_or("unknown error");
                    return Err(CodexError::Remote(msg.to_string()));
                }
                Ok(message.get("result").cloned().unwrap_or(Value::Null))
            }
            Ok(Err(err)) => Err(CodexError::Protocol(err)),
            Err(NotifyRecvError::Timeout) => Err(CodexError::Timeout(stage)),
            Err(NotifyRecvError::Cancelled) => Err(CodexError::Cancelled),
            Err(NotifyRecvError::Disconnected) => {
                Err(CodexError::Protocol("Codex router disconnected".into()))
            }
        }
    }
}
