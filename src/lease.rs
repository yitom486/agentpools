use crate::{AcquireError, AgentBackend, CancellationToken, TaskError};
use std::collections::VecDeque;
use std::sync::{Arc, Condvar, Mutex};

struct SlotState<T> {
    value: Option<T>,
    disconnected: bool,
}

pub(crate) struct SlotSender<T> {
    inner: Arc<(Mutex<SlotState<T>>, Condvar)>,
    sent: bool,
}

pub(crate) struct SlotReceiver<T> {
    inner: Arc<(Mutex<SlotState<T>>, Condvar)>,
}

pub(crate) fn oneshot_slot<T>() -> (SlotSender<T>, SlotReceiver<T>) {
    let inner = Arc::new((
        Mutex::new(SlotState {
            value: None,
            disconnected: false,
        }),
        Condvar::new(),
    ));
    (
        SlotSender {
            inner: Arc::clone(&inner),
            sent: false,
        },
        SlotReceiver { inner },
    )
}

impl<T> SlotSender<T> {
    pub(crate) fn send(mut self, value: T) {
        let (lock, cv) = &*self.inner;
        let mut state = lock.lock().unwrap_or_else(|error| error.into_inner());
        state.value = Some(value);
        self.sent = true;
        cv.notify_all();
    }
}

impl<T> Drop for SlotSender<T> {
    fn drop(&mut self) {
        if !self.sent {
            let (lock, cv) = &*self.inner;
            let mut state = lock.lock().unwrap_or_else(|error| error.into_inner());
            state.disconnected = true;
            cv.notify_all();
        }
    }
}

impl<T: Send + 'static> SlotReceiver<T> {
    pub(crate) fn wait(self) -> Option<T> {
        let (lock, cv) = &*self.inner;
        let mut state = lock.lock().unwrap_or_else(|error| error.into_inner());
        loop {
            if let Some(value) = state.value.take() {
                return Some(value);
            }
            if state.disconnected {
                return None;
            }
            state = cv.wait(state).unwrap_or_else(|error| error.into_inner());
        }
    }

    fn wait_cancellable(self, cancellation: &CancellationToken) -> WaitOutcome<T> {
        let wake_target = Arc::clone(&self.inner);
        let _reg = cancellation.register(move || {
            let (lock, cv) = &*wake_target;
            let _guard = lock.lock().unwrap_or_else(|error| error.into_inner());
            cv.notify_all();
        });
        let (lock, cv) = &*self.inner;
        let mut state = lock.lock().unwrap_or_else(|error| error.into_inner());
        loop {
            if cancellation.is_cancelled() {
                return WaitOutcome::Cancelled;
            }
            if let Some(value) = state.value.take() {
                return WaitOutcome::Ready(value);
            }
            if state.disconnected {
                return WaitOutcome::Disconnected;
            }
            state = cv.wait(state).unwrap_or_else(|error| error.into_inner());
        }
    }
}

enum WaitOutcome<T> {
    Ready(T),
    Cancelled,
    Disconnected,
}

struct CommandQueueState<B: AgentBackend> {
    commands: VecDeque<LeaseCommand<B>>,
    closed: bool,
}

pub(crate) struct CommandSender<B: AgentBackend> {
    inner: Arc<(Mutex<CommandQueueState<B>>, Condvar)>,
}

pub(crate) struct CommandReceiver<B: AgentBackend> {
    inner: Arc<(Mutex<CommandQueueState<B>>, Condvar)>,
}

pub(crate) fn command_queue<B: AgentBackend>() -> (CommandSender<B>, CommandReceiver<B>) {
    let inner = Arc::new((
        Mutex::new(CommandQueueState {
            commands: VecDeque::new(),
            closed: false,
        }),
        Condvar::new(),
    ));
    (
        CommandSender {
            inner: Arc::clone(&inner),
        },
        CommandReceiver { inner },
    )
}

impl<B: AgentBackend> CommandSender<B> {
    fn send(&self, command: LeaseCommand<B>) -> Result<(), ()> {
        let (lock, cv) = &*self.inner;
        let mut state = lock.lock().unwrap_or_else(|error| error.into_inner());
        if state.closed {
            return Err(());
        }
        state.commands.push_back(command);
        cv.notify_all();
        Ok(())
    }
}

impl<B: AgentBackend> Drop for CommandSender<B> {
    fn drop(&mut self) {
        let (lock, cv) = &*self.inner;
        let mut state = lock.lock().unwrap_or_else(|error| error.into_inner());
        state.closed = true;
        cv.notify_all();
    }
}

impl<B: AgentBackend> CommandReceiver<B> {
    pub(crate) fn close(&self) {
        let (lock, cv) = &*self.inner;
        let mut state = lock.lock().unwrap_or_else(|error| error.into_inner());
        state.closed = true;
        cv.notify_all();
    }

    pub(crate) fn recv_or_cancel(&self, force: &CancellationToken) -> Option<LeaseCommand<B>> {
        let wake_target = Arc::clone(&self.inner);
        let _reg = force.register(move || {
            let (lock, cv) = &*wake_target;
            let _guard = lock.lock().unwrap_or_else(|error| error.into_inner());
            cv.notify_all();
        });
        let (lock, cv) = &*self.inner;
        let mut state = lock.lock().unwrap_or_else(|error| error.into_inner());
        loop {
            if force.is_cancelled() {
                return None;
            }
            if let Some(cmd) = state.commands.pop_front() {
                return Some(cmd);
            }
            if state.closed {
                return None;
            }
            state = cv.wait(state).unwrap_or_else(|error| error.into_inner());
        }
    }
}

pub(crate) struct LeaseReady<B: AgentBackend> {
    pub(crate) agent_index: usize,
    pub(crate) commands: CommandSender<B>,
}

pub(crate) enum LeaseCommand<B: AgentBackend> {
    Ask {
        request: B::Request,
        cancellation: CancellationToken,
        result: SlotSender<Result<B::Response, TaskError<B::Error>>>,
    },
    Reset {
        completed: SlotSender<Option<B::Error>>,
    },
    Release {
        reset: bool,
        completed: Option<SlotSender<()>>,
    },
}

/// A queued request to reserve one worker. `wait` returns its exclusive lease.
/// Dropping this handle before `wait` cancels the pending reservation.
pub struct LeaseHandle<B: AgentBackend> {
    pub(crate) cancellation: Option<CancellationToken>,
    pub(crate) result: SlotReceiver<Result<LeaseReady<B>, AcquireError<B::Error>>>,
}

impl<B: AgentBackend> LeaseHandle<B> {
    pub fn cancel(&self) {
        if let Some(cancellation) = &self.cancellation {
            cancellation.cancel();
        }
    }

    pub fn cancellation_token(&self) -> CancellationToken {
        self.cancellation
            .as_ref()
            .expect("lease handle has not been consumed")
            .clone()
    }

    pub fn wait(mut self) -> Result<SessionLease<B>, AcquireError<B::Error>> {
        let cancellation = self
            .cancellation
            .as_ref()
            .expect("lease handle has not been consumed")
            .clone();
        // Dummy receiver swapped in only after wait_cancellable takes ownership.
        let (_, empty) = oneshot_slot();
        let receiver = std::mem::replace(&mut self.result, empty);
        let outcome = receiver.wait_cancellable(&cancellation);
        self.cancellation.take();
        match outcome {
            WaitOutcome::Cancelled => Err(AcquireError::Cancelled),
            WaitOutcome::Disconnected => Err(AcquireError::WorkerStopped),
            WaitOutcome::Ready(result) => result.map(|ready| SessionLease {
                agent_index: ready.agent_index,
                commands: Some(ready.commands),
            }),
        }
    }
}

impl<B: AgentBackend> Drop for LeaseHandle<B> {
    fn drop(&mut self) {
        if let Some(cancellation) = self.cancellation.take() {
            cancellation.cancel();
        }
    }
}

/// Exclusive access to one worker and its session across any number of calls.
/// The worker cannot take another task until this lease is finished or dropped.
pub struct SessionLease<B: AgentBackend> {
    agent_index: usize,
    commands: Option<CommandSender<B>>,
}

impl<B: AgentBackend> SessionLease<B> {
    pub fn agent_index(&self) -> usize {
        self.agent_index
    }

    /// Run one request on the reserved session. The caller can validate the
    /// response outside the pool and call `ask` again before releasing it.
    pub fn ask(&mut self, request: B::Request) -> Result<B::Response, TaskError<B::Error>> {
        self.ask_with_cancellation(request, CancellationToken::default())
    }

    /// Like `ask`, with a token that another thread may cancel while the
    /// adapter is running. A non-recoverable adapter failure closes the session;
    /// a later call on this lease opens a new session on the same worker.
    pub fn ask_with_cancellation(
        &mut self,
        request: B::Request,
        cancellation: CancellationToken,
    ) -> Result<B::Response, TaskError<B::Error>> {
        self.start_ask_with_cancellation(request, cancellation)?
            .wait()
    }

    /// Starts an ask without blocking, returning a [`PendingAsk`] handle so the
    /// caller can drain a concurrent stream before waiting for the final result.
    /// Dropping [`PendingAsk`] before `wait()` cancels the ask and waits for the
    /// worker slot to settle.
    pub fn start_ask_with_cancellation(
        &mut self,
        request: B::Request,
        cancellation: CancellationToken,
    ) -> Result<PendingAsk<'_, B>, TaskError<B::Error>> {
        let (sender, result) = oneshot_slot();
        let commands = self.commands.as_ref().ok_or(TaskError::WorkerStopped)?;
        commands
            .send(LeaseCommand::Ask {
                request,
                cancellation: cancellation.clone(),
                result: sender,
            })
            .map_err(|()| TaskError::WorkerStopped)?;
        Ok(PendingAsk {
            _lease: self,
            cancellation,
            result: Some(result),
        })
    }

    /// Close the worker's cached session so the next `ask` opens a fresh session.
    /// Any close error from the prior session is returned.
    pub fn reset(&mut self) -> Result<(), AcquireError<B::Error>> {
        let commands = self.commands.as_ref().ok_or(AcquireError::WorkerStopped)?;
        let (sender, completed) = oneshot_slot();
        commands
            .send(LeaseCommand::Reset { completed: sender })
            .map_err(|()| AcquireError::WorkerStopped)?;
        match completed.wait() {
            Some(Some(err)) => Err(AcquireError::Open(err)),
            Some(None) => Ok(()),
            None => Err(AcquireError::WorkerStopped),
        }
    }

    /// Release the worker and wait until it becomes available to the queue.
    pub fn finish(mut self) -> Result<(), AcquireError<B::Error>> {
        let commands = self.commands.take().ok_or(AcquireError::WorkerStopped)?;
        let (sender, completed) = oneshot_slot();
        commands
            .send(LeaseCommand::Release {
                reset: false,
                completed: Some(sender),
            })
            .map_err(|()| AcquireError::WorkerStopped)?;
        completed.wait().ok_or(AcquireError::WorkerStopped)
    }

    /// Release the worker and reset its cached session before returning it to the queue.
    pub fn finish_and_reset(mut self) -> Result<(), AcquireError<B::Error>> {
        let commands = self.commands.take().ok_or(AcquireError::WorkerStopped)?;
        let (sender, completed) = oneshot_slot();
        commands
            .send(LeaseCommand::Release {
                reset: true,
                completed: Some(sender),
            })
            .map_err(|()| AcquireError::WorkerStopped)?;
        completed.wait().ok_or(AcquireError::WorkerStopped)
    }
}

impl<B: AgentBackend> Drop for SessionLease<B> {
    fn drop(&mut self) {
        if let Some(commands) = self.commands.take() {
            let _ = commands.send(LeaseCommand::Release {
                reset: false,
                completed: None,
            });
        }
    }
}

type AskOutcome<B> = Result<<B as AgentBackend>::Response, TaskError<<B as AgentBackend>::Error>>;

/// In-flight ask started via [`SessionLease::start_ask_with_cancellation`].
pub struct PendingAsk<'a, B: AgentBackend> {
    _lease: &'a mut SessionLease<B>,
    cancellation: CancellationToken,
    result: Option<SlotReceiver<AskOutcome<B>>>,
}

impl<B: AgentBackend> PendingAsk<'_, B> {
    pub fn cancellation_token(&self) -> &CancellationToken {
        &self.cancellation
    }

    pub fn wait(mut self) -> Result<B::Response, TaskError<B::Error>> {
        self.result
            .take()
            .and_then(SlotReceiver::wait)
            .unwrap_or(Err(TaskError::WorkerStopped))
    }
}

impl<B: AgentBackend> Drop for PendingAsk<'_, B> {
    fn drop(&mut self) {
        if let Some(result) = self.result.take() {
            self.cancellation.cancel();
            let _ = result.wait();
        }
    }
}
