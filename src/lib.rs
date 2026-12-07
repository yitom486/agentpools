//! A bounded, reusable session pool for agent-backed tasks.
//!
//! The pool schedules requests and owns session lifetimes. An [`AgentBackend`]
//! owns the protocol, tools, permissions, and the exact session configuration.
//! In particular, an ACP adapter can forward caller-provided MCP servers
//! unchanged when it opens a session; this crate does not parse MCP settings.

mod activity;
mod backend;
mod cancellation;
mod error;
mod lease;
mod pool;
mod stream;

pub use activity::{
    ActivityEvent, ActivitySink, activity_sink, drain_activity, record_activity,
    record_activity_detail,
};

pub use backend::{AgentBackend, AgentSession};
pub use cancellation::{CancelRegistration, CancellationToken, WakeSignal, child_linked};
pub use error::{AcquireError, BuildError, TaskError};
pub use lease::{LeaseHandle, PendingAsk, SessionLease};
pub use pool::{AgentPool, PoolConfig, PoolStatus, ShutdownMode, ShutdownReport};
pub use stream::{
    StreamEvent, StreamReceiver, StreamSender, emit_stream, stream_channel,
    stream_channel_with_cancellation,
};
