//! Versioned, JSON-serializable configuration for `acp-engine` sidecar pools.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fmt;
use std::path::PathBuf;
use std::time::Duration;

use agentpools::{AgentPool, BuildError};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    AcpEngineBackend, AcpEngineConfig, DEFAULT_ACP_ENGINE_PROGRAM, DEFAULT_ACP_ENGINE_RUNTIME,
    SharedAcpEngineBackend,
};

/// Version of the standalone `acp-engine` JSON pool configuration contract.
pub const ACP_ENGINE_POOL_API_VERSION: u16 = 1;

/// Lifecycle timeout values, in milliseconds, for JSON interoperability.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AcpEngineTimeoutOptions {
    #[serde(default = "default_handshake_timeout_ms")]
    pub handshake_ms: u64,
    #[serde(default = "default_prompt_timeout_ms")]
    pub prompt_ms: u64,
    #[serde(default = "default_close_timeout_ms")]
    pub close_ms: u64,
    #[serde(default)]
    pub prompt_idle_ms: Option<u64>,
}

impl Default for AcpEngineTimeoutOptions {
    fn default() -> Self {
        Self {
            handshake_ms: default_handshake_timeout_ms(),
            prompt_ms: default_prompt_timeout_ms(),
            close_ms: default_close_timeout_ms(),
            prompt_idle_ms: None,
        }
    }
}

/// Serializable configuration for one `acp-engine` worker.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AcpEngineAgentOptions {
    #[serde(default = "default_program")]
    pub program: String,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    pub cwd: PathBuf,
    #[serde(default)]
    pub engine_runtime: Option<String>,
    #[serde(default)]
    pub custom_command: Option<String>,
    #[serde(default)]
    pub custom_args: Vec<String>,
    #[serde(default)]
    pub data_dir: Option<PathBuf>,
    #[serde(default)]
    pub proxy: Option<Value>,
    #[serde(default)]
    pub resources: Option<Value>,
    #[serde(default)]
    pub host_capabilities: Option<Value>,
    #[serde(default)]
    pub terminal_env: Option<Value>,
    #[serde(default)]
    pub max_read_bytes: Option<u64>,
    #[serde(default)]
    pub terminal_output_byte_limit: Option<u64>,
    #[serde(default)]
    pub auth_method: Option<String>,
    #[serde(default)]
    pub mcp_servers: Vec<Value>,
    #[serde(default)]
    pub trusted_mcp_tools: Option<Vec<Value>>,
    #[serde(default)]
    pub resume_session_id: Option<String>,
    #[serde(default)]
    pub restore_policy: Option<String>,
    #[serde(default, deserialize_with = "deserialize_code_mode")]
    pub code_mode: Option<bool>,
    #[serde(default)]
    pub suppress_replay_updates: Option<bool>,
    #[serde(default)]
    pub native_options: Option<Value>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub effort: Option<String>,
    #[serde(default)]
    pub mode: Option<String>,
    #[serde(default)]
    pub config_options: BTreeMap<String, Value>,
    #[serde(default)]
    pub timeouts: AcpEngineTimeoutOptions,
    #[serde(default)]
    pub inherit_stderr: bool,
    #[serde(default)]
    pub auto_approve_permissions: bool,
    #[serde(default = "default_true")]
    pub ephemeral: bool,
    /// Per-agent process-sharing override (`true` = shared multi-session sidecar, `false` = isolated process).
    #[serde(default)]
    pub shared_process: Option<bool>,
}

/// Concrete language-neutral configuration for an `acp-engine` pool.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AcpEnginePoolOptions {
    pub api_version: u16,
    pub agents: Vec<AcpEngineAgentOptions>,
    #[serde(default = "default_max_queued")]
    pub max_queued: usize,
    #[serde(default = "default_true")]
    pub shared_process: bool,
}

impl AcpEnginePoolOptions {
    /// Build a shared-process multi-thread pool by default (`SharedAcpEngineBackend`).
    pub fn build(self) -> Result<AgentPool<SharedAcpEngineBackend>, AcpEnginePoolBuildError> {
        let (configs, max_queued) = self.into_configs()?;
        let backend = SharedAcpEngineBackend::new();
        let agents = configs
            .into_iter()
            .map(|config| (backend.clone(), config))
            .collect();
        AgentPool::with_agents(agents, max_queued).map_err(AcpEnginePoolBuildError::Pool)
    }

    /// Explicitly build a 1:1 isolated multi-process pool (`AcpEngineBackend`).
    pub fn build_standalone(self) -> Result<AgentPool<AcpEngineBackend>, AcpEnginePoolBuildError> {
        let (configs, max_queued) = self.into_configs()?;
        let agents = configs
            .into_iter()
            .map(|config| (AcpEngineBackend, config))
            .collect();
        AgentPool::with_agents(agents, max_queued).map_err(AcpEnginePoolBuildError::Pool)
    }

    fn into_configs(self) -> Result<(Vec<AcpEngineConfig>, usize), AcpEnginePoolBuildError> {
        if self.api_version != ACP_ENGINE_POOL_API_VERSION {
            return Err(AcpEnginePoolBuildError::UnsupportedApiVersion(
                self.api_version,
            ));
        }
        if self.agents.is_empty() {
            return Err(AcpEnginePoolBuildError::NoAgents);
        }
        if self.max_queued == 0 {
            return Err(AcpEnginePoolBuildError::InvalidQueueCapacity);
        }
        let mut configs = Vec::with_capacity(self.agents.len());
        for (index, agent) in self.agents.into_iter().enumerate() {
            configs.push(agent.into_config(index)?);
        }
        Ok((configs, self.max_queued))
    }
}

impl AcpEngineAgentOptions {
    pub fn into_config(self, index: usize) -> Result<AcpEngineConfig, AcpEnginePoolBuildError> {
        if self.program.trim().is_empty() {
            return Err(AcpEnginePoolBuildError::InvalidAgent {
                index,
                reason: "program must not be empty",
            });
        }
        if !self.cwd.is_absolute() {
            return Err(AcpEnginePoolBuildError::InvalidAgent {
                index,
                reason: "cwd must be an absolute path",
            });
        }
        let has_custom = self
            .custom_command
            .as_deref()
            .is_some_and(|cmd| !cmd.trim().is_empty());
        let resolved_runtime = match self.engine_runtime {
            Some(rt) => {
                if rt.trim().is_empty() && !has_custom {
                    return Err(AcpEnginePoolBuildError::InvalidAgent {
                        index,
                        reason: "engineRuntime or customCommand must be set",
                    });
                }
                if rt.trim().is_empty() && has_custom {
                    "custom".to_owned()
                } else {
                    rt
                }
            }
            None => {
                if has_custom {
                    "custom".to_owned()
                } else {
                    DEFAULT_ACP_ENGINE_RUNTIME.to_owned()
                }
            }
        };
        if self.timeouts.handshake_ms == 0
            || self.timeouts.prompt_ms == 0
            || self.timeouts.close_ms == 0
        {
            return Err(AcpEnginePoolBuildError::InvalidAgent {
                index,
                reason: "timeouts must be greater than zero milliseconds",
            });
        }
        for value in self.config_options.values() {
            if !value.is_string() && !value.is_boolean() {
                return Err(AcpEnginePoolBuildError::InvalidAgent {
                    index,
                    reason: "configOptions values must be strings or booleans",
                });
            }
        }

        let mut config = AcpEngineConfig::new(self.cwd)
            .with_program(self.program)
            .with_args(self.args.into_iter().map(OsString::from))
            .with_engine_runtime(resolved_runtime)
            .with_auto_approve_permissions(self.auto_approve_permissions)
            .with_ephemeral(self.ephemeral);
        config.env = self.env;
        config.custom_command = self.custom_command;
        config.custom_args = self.custom_args;
        config.data_dir = self.data_dir;
        config.proxy = self.proxy;
        config.resources = self.resources;
        config.host_capabilities = self.host_capabilities;
        config.terminal_env = self.terminal_env;
        config.max_read_bytes = self.max_read_bytes;
        config.terminal_output_byte_limit = self.terminal_output_byte_limit;
        config.auth_method = self.auth_method;
        config.mcp_servers = self.mcp_servers;
        config.trusted_mcp_tools = self.trusted_mcp_tools;
        config.resume_session_id = self.resume_session_id;
        config.restore_policy = self.restore_policy;
        config.code_mode = self.code_mode;
        config.suppress_replay_updates = self.suppress_replay_updates;
        config.native_options = self.native_options;
        config.model = self.model;
        config.effort = self.effort;
        config.mode = self.mode;
        config.config_options = self.config_options;
        config.handshake_timeout = Duration::from_millis(self.timeouts.handshake_ms);
        config.prompt_timeout = Duration::from_millis(self.timeouts.prompt_ms);
        config.prompt_idle_timeout = self.timeouts.prompt_idle_ms.map(Duration::from_millis);
        config.close_timeout = Duration::from_millis(self.timeouts.close_ms);
        config.inherit_stderr = self.inherit_stderr;
        Ok(config)
    }
}

/// Error returned while constructing an `acp-engine` pool from JSON options.
#[derive(Debug)]
pub enum AcpEnginePoolBuildError {
    UnsupportedApiVersion(u16),
    NoAgents,
    InvalidQueueCapacity,
    InvalidAgent { index: usize, reason: &'static str },
    Pool(BuildError),
}

impl fmt::Display for AcpEnginePoolBuildError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnsupportedApiVersion(version) => write!(
                f,
                "unsupported acp-engine pool API version {version}; expected {ACP_ENGINE_POOL_API_VERSION}"
            ),
            Self::NoAgents => write!(f, "at least one acp-engine agent must be configured"),
            Self::InvalidQueueCapacity => write!(f, "maxQueued must be greater than zero"),
            Self::InvalidAgent { index, reason } => {
                write!(f, "invalid acp-engine agent at index {index}: {reason}")
            }
            Self::Pool(error) => write!(f, "cannot create acp-engine agent pool: {error}"),
        }
    }
}

impl std::error::Error for AcpEnginePoolBuildError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Pool(error) => Some(error),
            _ => None,
        }
    }
}

fn default_program() -> String {
    DEFAULT_ACP_ENGINE_PROGRAM.to_owned()
}

fn default_max_queued() -> usize {
    128
}

fn default_handshake_timeout_ms() -> u64 {
    30_000
}

fn default_prompt_timeout_ms() -> u64 {
    300_000
}

fn default_close_timeout_ms() -> u64 {
    3_000
}

fn default_true() -> bool {
    true
}

fn deserialize_code_mode<'de, D>(deserializer: D) -> Result<Option<bool>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value: Option<Value> = Option::deserialize(deserializer)?;
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Bool(flag)) => Ok(Some(flag)),
        Some(Value::String(mode)) => match mode.as_str() {
            "on" => Ok(Some(true)),
            "off" => Ok(Some(false)),
            other => Err(serde::de::Error::custom(format!(
                "invalid codeMode {other:?}; expected boolean, \"on\", or \"off\""
            ))),
        },
        Some(other) => Err(serde::de::Error::custom(format!(
            "invalid codeMode {other}; expected boolean, \"on\", or \"off\""
        ))),
    }
}
