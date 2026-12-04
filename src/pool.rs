use crate::lease::{LeaseCommand, LeaseReady, LeaseReply, LeaseSender};
use crate::{
    AcquireError, AgentBackend, AgentSession, BuildError, CancellationToken, LeaseHandle,
    SessionLease, TaskError,
};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::thread::{self, JoinHandle};
use std::time::Duration;

/// Limits both live sessions and requests waiting to be assigned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PoolConfig {
    pub workers: usize,
    pub max_queued: usize,
}

impl Default for PoolConfig {
    fn default() -> Self {
        Self {
            workers: 4,
            max_queued: 128,
        }
    }
}

/// Whether a later lease on a worker inherits its prior conversation.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum SessionPolicy {
    #[default]
    Fresh,
    Reuse,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShutdownMode {
    /// Finish queued requests before closing sessions.
    Drain,
    /// Reject queued requests; running requests are allowed to finish.
    CancelPending,
    /// Reject queued requests, cancel running tasks immediately, and exit active leases cleanly.
    Force,
}

/// Session close errors are preserved for the caller; a panicked worker is
/// counted separately. A protocol adapter should enforce finite I/O timeouts.
pub struct ShutdownReport<Error> {
    pub close_errors: Vec<Error>,
    pub panicked_workers: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PoolStatus {
    pub queued: usize,
    pub active: usize,
    pub closed: bool,
}

struct LeaseRequest<B: AgentBackend> {
    target: Option<usize>,
    cancellation: CancellationToken,
    result: LeaseSender<B>,
}

struct Queue<B: AgentBackend> {
    jobs: VecDeque<LeaseRequest<B>>,
    closed: bool,
}

struct Shared<B: AgentBackend> {
    queue: Mutex<Queue<B>>,
    ready: Condvar,
    active: AtomicUsize,
    force_shutdown: AtomicBool,
    active_ask_tokens: Mutex<Vec<Option<CancellationToken>>>,
    max_queued: usize,
    agent_count: usize,
    session_policy: SessionPolicy,
}

struct WorkerAgent<B: AgentBackend> {
    backend: Arc<B>,
    session_config: Arc<B::Config>,
}

/// A persistent, bounded pool. Sessions start lazily and persist within a
/// lease. Reusing a conversation across leases requires `SessionPolicy::Reuse`.
pub struct AgentPool<B: AgentBackend> {
    shared: Arc<Shared<B>>,
    workers: Vec<JoinHandle<Option<B::Error>>>,
}

impl<B: AgentBackend> AgentPool<B> {
    pub fn new(
        backend: B,
        session_config: B::Config,
        config: PoolConfig,
    ) -> Result<Self, BuildError> {
        Self::new_with_policy(backend, session_config, config, SessionPolicy::Fresh)
    }

    pub fn new_with_policy(
        backend: B,
        session_config: B::Config,
        config: PoolConfig,
        session_policy: SessionPolicy,
    ) -> Result<Self, BuildError> {
        if config.workers == 0 || config.max_queued == 0 {
            return Err(BuildError::InvalidConfig);
        }
        let backend = Arc::new(backend);
        let session_config = Arc::new(session_config);
        let agents = (0..config.workers)
            .map(|_| WorkerAgent {
                backend: Arc::clone(&backend),
                session_config: Arc::clone(&session_config),
            })
            .collect();
        Self::start(agents, config.max_queued, session_policy)
    }

    /// Start one worker per supplied Agent and configuration pair. This can
    /// mix profiles or model settings within an adapter. Protocols with
    /// different Rust types can be wrapped by a caller-defined enum adapter.
    pub fn with_agents(agents: Vec<(B, B::Config)>, max_queued: usize) -> Result<Self, BuildError> {
        Self::with_agents_and_policy(agents, max_queued, SessionPolicy::Fresh)
    }

    pub fn with_agents_and_policy(
        agents: Vec<(B, B::Config)>,
        max_queued: usize,
        session_policy: SessionPolicy,
    ) -> Result<Self, BuildError> {
        if agents.is_empty() || max_queued == 0 {
            return Err(BuildError::InvalidConfig);
        }
        let agents = agents
            .into_iter()
            .map(|(backend, session_config)| WorkerAgent {
                backend: Arc::new(backend),
                session_config: Arc::new(session_config),
            })
            .collect();
        Self::start(agents, max_queued, session_policy)
    }

    fn start(
        agents: Vec<WorkerAgent<B>>,
        max_queued: usize,
        session_policy: SessionPolicy,
    ) -> Result<Self, BuildError> {
        let agent_count = agents.len();
        let shared = Arc::new(Shared {
            queue: Mutex::new(Queue {
                jobs: VecDeque::new(),
                closed: false,
            }),
            ready: Condvar::new(),
            active: AtomicUsize::new(0),
            force_shutdown: AtomicBool::new(false),
            active_ask_tokens: Mutex::new(vec![None; agent_count]),
            max_queued,
            agent_count,
            session_policy,
        });
        let mut pool = Self {
            shared,
            workers: Vec::with_capacity(agents.len()),
        };
        for (index, agent) in agents.into_iter().enumerate() {
            let shared = Arc::clone(&pool.shared);
            match thread::Builder::new()
                .name(format!("agentpools-{index}"))
                .spawn(move || worker(shared, agent, index))
            {
                Ok(handle) => pool.workers.push(handle),
                Err(error) => {
                    let _ = pool.shutdown(ShutdownMode::CancelPending);
                    return Err(BuildError::Spawn(error));
                }
            }
        }
        Ok(pool)
    }

    /// Block until an idle worker has opened its session and reserve it until
    /// the returned lease is finished or dropped. Business validation between
    /// `ask` calls is part of the reservation.
    pub fn acquire(&self) -> Result<SessionLease<B>, AcquireError<B::Error>> {
        self.request_lease()?.wait()
    }

    /// Reserve a specific zero-based worker for a multi-round interaction.
    pub fn acquire_to(
        &self,
        agent_index: usize,
    ) -> Result<SessionLease<B>, AcquireError<B::Error>> {
        self.request_lease_to(agent_index)?.wait()
    }

    /// Queue an exclusive reservation without blocking the caller. This is
    /// useful for async runtimes and language bindings that wait elsewhere.
    pub fn request_lease(&self) -> Result<LeaseHandle<B>, AcquireError<B::Error>> {
        self.request_lease_routed(None)
    }

    /// Like `request_lease`, but reserve a chosen worker.
    pub fn request_lease_to(
        &self,
        agent_index: usize,
    ) -> Result<LeaseHandle<B>, AcquireError<B::Error>> {
        self.request_lease_routed(Some(agent_index))
    }

    fn request_lease_routed(
        &self,
        target: Option<usize>,
    ) -> Result<LeaseHandle<B>, AcquireError<B::Error>> {
        let mut queue = self.shared.queue.lock().unwrap_or_else(|e| e.into_inner());
        if queue.closed {
            return Err(AcquireError::Closed);
        }
        if target.is_some_and(|index| index >= self.shared.agent_count) {
            return Err(AcquireError::NoSuchAgent);
        }
        if queue
            .jobs
            .iter()
            .filter(|job| !job.cancellation.is_cancelled())
            .count()
            >= self.shared.max_queued
        {
            return Err(AcquireError::QueueFull);
        }
        let (reply, result) = LeaseReply::channel();
        let weak_reply = Arc::downgrade(&reply);
        let weak_shared = Arc::downgrade(&self.shared);
        let cancellation = CancellationToken::with_hook(move |token| {
            let removed = weak_shared.upgrade().and_then(|shared| {
                let mut queue = shared.queue.lock().unwrap_or_else(|e| e.into_inner());
                let pos = queue
                    .jobs
                    .iter()
                    .position(|job| job.cancellation.same_request(token))?;
                queue.jobs.remove(pos)
            });
            // Completing a removed request may wake arbitrary caller code. Do
            // so only once the queue lock has been released.
            if let Some(reply) = weak_reply.upgrade() {
                reply.notify_cancelled();
            }
            drop(removed);
        });
        queue.jobs.push_back(LeaseRequest {
            target,
            cancellation: cancellation.clone(),
            result,
        });
        self.shared.ready.notify_all();
        Ok(LeaseHandle {
            cancellation: Some(cancellation),
            reply,
        })
    }

    pub fn status(&self) -> PoolStatus {
        let queue = self.shared.queue.lock().unwrap_or_else(|e| e.into_inner());
        PoolStatus {
            queued: queue
                .jobs
                .iter()
                .filter(|job| !job.cancellation.is_cancelled())
                .count(),
            active: self.shared.active.load(Ordering::Acquire),
            closed: queue.closed,
        }
    }

    /// Stop accepting leases, then join workers and close their sessions.
    /// With `Drain` or `CancelPending`, active leases must be finished or dropped before return.
    /// With `Force`, running tasks are cancelled and unreturned leases are detached promptly.
    pub fn shutdown(&mut self, mode: ShutdownMode) -> ShutdownReport<B::Error> {
        if mode == ShutdownMode::Force {
            self.shared.force_shutdown.store(true, Ordering::Release);
            let tokens = self
                .shared
                .active_ask_tokens
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            for token in tokens.into_iter().flatten() {
                token.cancel();
            }
        }
        let pending = {
            let mut queue = self.shared.queue.lock().unwrap_or_else(|e| e.into_inner());
            queue.closed = true;
            let pending = if matches!(mode, ShutdownMode::CancelPending | ShutdownMode::Force) {
                std::mem::take(&mut queue.jobs)
            } else {
                VecDeque::new()
            };
            self.shared.ready.notify_all();
            pending
        };
        for request in pending {
            request.cancellation.cancel();
            request.result.send(Err(AcquireError::Cancelled));
        }
        let mut report = ShutdownReport {
            close_errors: Vec::new(),
            panicked_workers: 0,
        };
        for handle in self.workers.drain(..) {
            match handle.join() {
                Ok(Some(error)) => report.close_errors.push(error),
                Ok(None) => {}
                Err(_) => report.panicked_workers += 1,
            }
        }
        report
    }
}

impl<B: AgentBackend> Drop for AgentPool<B> {
    fn drop(&mut self) {
        let _ = self.shutdown(ShutdownMode::CancelPending);
    }
}

struct ReleaseAck<E> {
    sender: mpsc::Sender<Option<E>>,
    close_error: Option<E>,
}

fn worker<B: AgentBackend>(
    shared: Arc<Shared<B>>,
    agent: WorkerAgent<B>,
    index: usize,
) -> Option<B::Error> {
    let mut session: Option<B::Session> = None;
    loop {
        let work = {
            let mut queue = shared.queue.lock().unwrap_or_else(|e| e.into_inner());
            loop {
                let eligible = queue
                    .jobs
                    .iter()
                    .position(|request| request.target.is_none_or(|target| target == index));
                if let Some(work) = eligible.and_then(|position| queue.jobs.remove(position)) {
                    shared.active.fetch_add(1, Ordering::AcqRel);
                    break Some(work);
                }
                if queue.closed {
                    break None;
                }
                queue = shared.ready.wait(queue).unwrap_or_else(|e| e.into_inner());
            }
        };
        let Some(work) = work else { break };
        let release_ack = run_lease(&shared, &agent, &mut session, index, work);
        shared.active.fetch_sub(1, Ordering::AcqRel);
        if let Some(ack) = release_ack {
            let _ = ack.sender.send(ack.close_error);
        }
    }
    session.and_then(|mut session| session.close().err())
}

fn run_lease<B: AgentBackend>(
    shared: &Shared<B>,
    agent: &WorkerAgent<B>,
    session: &mut Option<B::Session>,
    index: usize,
    request: LeaseRequest<B>,
) -> Option<ReleaseAck<B::Error>> {
    if shared.force_shutdown.load(Ordering::Acquire) || request.cancellation.is_cancelled() {
        request.result.send(Err(AcquireError::Cancelled));
        return None;
    }
    if session.is_none() {
        match agent.backend.open(&agent.session_config) {
            Ok(opened) => *session = Some(opened),
            Err(error) => {
                request.result.send(Err(AcquireError::Open(error)));
                return None;
            }
        }
    }
    if shared.force_shutdown.load(Ordering::Acquire) || request.cancellation.is_cancelled() {
        request.result.send(Err(AcquireError::Cancelled));
        return None;
    }
    let (commands, receiver) = mpsc::channel();
    request.result.send(Ok(LeaseReady {
        agent_index: index,
        commands,
        reuse_session: shared.session_policy == SessionPolicy::Reuse,
    }));
    loop {
        if shared.force_shutdown.load(Ordering::Acquire) {
            return None;
        }
        match receiver.recv_timeout(Duration::from_millis(25)) {
            Ok(LeaseCommand::Ask {
                request,
                cancellation,
                result,
            }) => {
                if shared.force_shutdown.load(Ordering::Acquire) || cancellation.is_cancelled() {
                    let _ = result.send(Err(TaskError::Cancelled));
                    if shared.force_shutdown.load(Ordering::Acquire) {
                        return None;
                    }
                    continue;
                }
                if session.is_none() {
                    match agent.backend.open(&agent.session_config) {
                        Ok(opened) => *session = Some(opened),
                        Err(error) => {
                            let _ = result.send(Err(TaskError::Open(error)));
                            continue;
                        }
                    }
                }
                {
                    let mut tokens = shared
                        .active_ask_tokens
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    tokens[index] = Some(cancellation.clone());
                }
                if shared.force_shutdown.load(Ordering::Acquire) {
                    cancellation.cancel();
                }
                let run_result = session
                    .as_mut()
                    .expect("session just opened")
                    .run(request, &cancellation);
                {
                    let mut tokens = shared
                        .active_ask_tokens
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    tokens[index] = None;
                }
                let outcome = match run_result {
                    Ok(_response) if cancellation.is_cancelled() => Err(TaskError::Cancelled),
                    Ok(response) => Ok(response),
                    Err(source) => {
                        let close = if !cancellation.is_cancelled()
                            && session
                                .as_ref()
                                .expect("session just ran")
                                .can_retry_after(&source)
                        {
                            None
                        } else {
                            session.take().and_then(|mut session| session.close().err())
                        };
                        Err(TaskError::Run { source, close })
                    }
                };
                let _ = result.send(outcome);
            }
            Ok(LeaseCommand::Reset { completed }) => {
                let close_err = session.take().and_then(|mut s| s.close().err());
                let _ = completed.send(close_err);
            }
            Ok(LeaseCommand::Release { reset, completed }) => {
                let close_error = if reset {
                    session.take().and_then(|mut session| session.close().err())
                } else {
                    None
                };
                return completed.map(|sender| ReleaseAck {
                    sender,
                    close_error,
                });
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                if shared.session_policy == SessionPolicy::Fresh
                    && let Some(mut stale) = session.take()
                {
                    let _ = stale.close();
                }
                return None;
            }
        }
    }
}
