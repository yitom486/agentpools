use crate::{AcquireError, AgentBackend, CancellationToken, TaskError};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::task::{Context, Poll, Waker};

pub(crate) struct LeaseReady<B: AgentBackend> {
    pub(crate) agent_index: usize,
    pub(crate) commands: mpsc::Sender<LeaseCommand<B>>,
    pub(crate) reuse_session: bool,
}

pub(crate) enum LeaseCommand<B: AgentBackend> {
    Ask {
        request: B::Request,
        cancellation: CancellationToken,
        result: mpsc::Sender<Result<B::Response, TaskError<B::Error>>>,
    },
    Reset {
        completed: mpsc::Sender<Option<B::Error>>,
    },
    Release {
        reset: bool,
        completed: Option<mpsc::Sender<Option<B::Error>>>,
    },
}

type LeaseResult<B> = Result<LeaseReady<B>, AcquireError<<B as AgentBackend>::Error>>;

struct ReplyState<B: AgentBackend> {
    result: Option<LeaseResult<B>>,
    waker: Option<Waker>,
    abandoned: bool,
}

pub(crate) struct LeaseReply<B: AgentBackend> {
    state: Mutex<ReplyState<B>>,
    ready: Condvar,
}

impl<B: AgentBackend> LeaseReply<B> {
    pub(crate) fn channel() -> (Arc<Self>, LeaseSender<B>) {
        let reply = Arc::new(Self {
            state: Mutex::new(ReplyState {
                result: None,
                waker: None,
                abandoned: false,
            }),
            ready: Condvar::new(),
        });
        (Arc::clone(&reply), LeaseSender(Some(reply)))
    }

    pub(crate) fn notify_cancelled(&self) {
        let (waker, stale_result) = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state.abandoned = true;
            (state.waker.take(), state.result.take())
        };
        drop(stale_result);
        self.ready.notify_all();
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    fn publish(&self, result: LeaseResult<B>) {
        let waker = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if state.abandoned {
                return;
            }
            state.result = Some(result);
            state.waker.take()
        };
        self.ready.notify_all();
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

pub(crate) struct LeaseSender<B: AgentBackend>(Option<Arc<LeaseReply<B>>>);

impl<B: AgentBackend> LeaseSender<B> {
    pub(crate) fn send(mut self, result: LeaseResult<B>) {
        if let Some(reply) = self.0.take() {
            reply.publish(result);
        }
    }
}

impl<B: AgentBackend> Drop for LeaseSender<B> {
    fn drop(&mut self) {
        if let Some(reply) = self.0.take() {
            reply.publish(Err(AcquireError::WorkerStopped));
        }
    }
}

/// A queued request to reserve one worker. Supports blocking `wait` and
/// non-blocking `.await`. Dropping it before completion cancels the reservation.
pub struct LeaseHandle<B: AgentBackend> {
    pub(crate) cancellation: Option<CancellationToken>,
    pub(crate) reply: Arc<LeaseReply<B>>,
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
        let reply = Arc::clone(&self.reply);
        let mut state = reply.state.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if let Some(result) = self.take_result(&mut state) {
                return result;
            }
            state = reply.ready.wait(state).unwrap_or_else(|e| e.into_inner());
        }
    }

    fn take_result(
        &mut self,
        state: &mut ReplyState<B>,
    ) -> Option<Result<SessionLease<B>, AcquireError<B::Error>>> {
        let token = self.cancellation.as_ref()?;
        if token.is_cancelled() {
            self.cancellation.take();
            return Some(Err(AcquireError::Cancelled));
        }
        let result = state.result.take()?;
        self.cancellation.take();
        Some(result.map(|ready| SessionLease {
            agent_index: ready.agent_index,
            commands: Some(ready.commands),
            reuse_session: ready.reuse_session,
        }))
    }
}

impl<B: AgentBackend> Future for LeaseHandle<B> {
    type Output = Result<SessionLease<B>, AcquireError<B::Error>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let reply = Arc::clone(&self.reply);
        let waker = cx.waker().clone();
        let old_waker = {
            let mut state = reply.state.lock().unwrap_or_else(|e| e.into_inner());
            assert!(
                self.cancellation.is_some(),
                "lease handle polled after completion"
            );
            if let Some(result) = self.take_result(&mut state) {
                return Poll::Ready(result);
            }
            if state
                .waker
                .as_ref()
                .is_some_and(|current| current.will_wake(&waker))
            {
                None
            } else {
                state.waker.replace(waker)
            }
        };
        drop(old_waker);
        Poll::Pending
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
    commands: Option<mpsc::Sender<LeaseCommand<B>>>,
    reuse_session: bool,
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
        let (sender, result) = mpsc::channel();
        let commands = self.commands.as_ref().ok_or(TaskError::WorkerStopped)?;
        commands
            .send(LeaseCommand::Ask {
                request,
                cancellation,
                result: sender,
            })
            .map_err(|_| TaskError::WorkerStopped)?;
        result.recv().unwrap_or(Err(TaskError::WorkerStopped))
    }

    /// Close the worker's cached session so the next `ask` opens a fresh session.
    /// Any close error from the prior session is returned.
    pub fn reset(&mut self) -> Result<(), AcquireError<B::Error>> {
        let commands = self.commands.as_ref().ok_or(AcquireError::WorkerStopped)?;
        let (sender, completed) = mpsc::channel();
        commands
            .send(LeaseCommand::Reset { completed: sender })
            .map_err(|_| AcquireError::WorkerStopped)?;
        match completed.recv() {
            Ok(Some(err)) => Err(AcquireError::Close(err)),
            Ok(None) => Ok(()),
            Err(_) => Err(AcquireError::WorkerStopped),
        }
    }

    /// Release the worker. By default, the session is closed before reuse of
    /// the worker; explicit warm-session pools keep it.
    pub fn finish(mut self) -> Result<(), AcquireError<B::Error>> {
        self.release(!self.reuse_session)
    }

    /// Release the worker and discard its session even in warm-session pools.
    pub fn finish_and_reset(mut self) -> Result<(), AcquireError<B::Error>> {
        self.release(true)
    }

    fn release(&mut self, reset: bool) -> Result<(), AcquireError<B::Error>> {
        let commands = self.commands.take().ok_or(AcquireError::WorkerStopped)?;
        let (sender, completed) = mpsc::channel();
        commands
            .send(LeaseCommand::Release {
                reset,
                completed: Some(sender),
            })
            .map_err(|_| AcquireError::WorkerStopped)?;
        match completed.recv() {
            Ok(Some(error)) => Err(AcquireError::Close(error)),
            Ok(None) => Ok(()),
            Err(_) => Err(AcquireError::WorkerStopped),
        }
    }
}

impl<B: AgentBackend> Drop for SessionLease<B> {
    fn drop(&mut self) {
        if let Some(commands) = self.commands.take() {
            let _ = commands.send(LeaseCommand::Release {
                reset: !self.reuse_session,
                completed: None,
            });
        }
    }
}
