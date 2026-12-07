//! Cross-platform stdio child process management and JSON stream parsing.

use std::collections::{HashMap, VecDeque};
use std::ffi::OsString;
use std::fmt;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::path::PathBuf;
use std::process::{Child, ChildStderr, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use agentpools::{CancellationToken, WakeSignal};
use serde_json::Value;

#[cfg(unix)]
use std::os::unix::process::CommandExt;

#[derive(Debug)]
pub enum TransportError {
    Spawn(io::Error),
    Io(io::Error),
    Protocol(String),
    Remote(String),
    Timeout,
    Cancelled,
}

impl fmt::Display for TransportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Spawn(err) => write!(f, "cannot spawn process: {err}"),
            Self::Io(err) => write!(f, "transport I/O failed: {err}"),
            Self::Protocol(err) => write!(f, "protocol error: {err}"),
            Self::Remote(err) => write!(f, "remote error: {err}"),
            Self::Timeout => write!(f, "operation timed out"),
            Self::Cancelled => write!(f, "operation cancelled"),
        }
    }
}

impl std::error::Error for TransportError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Spawn(err) | Self::Io(err) => Some(err),
            _ => None,
        }
    }
}

impl From<io::Error> for TransportError {
    fn from(err: io::Error) -> Self {
        Self::Io(err)
    }
}

/// Cross-platform process launch configuration.
#[derive(Clone, Debug)]
pub struct ProcessConfig {
    pub program: PathBuf,
    pub args: Vec<OsString>,
    pub env: HashMap<OsString, OsString>,
    pub cwd: PathBuf,
    pub inherit_stderr: bool,
}

impl ProcessConfig {
    pub fn new(program: impl Into<PathBuf>, cwd: impl Into<PathBuf>) -> Self {
        Self {
            program: program.into(),
            args: Vec::new(),
            env: HashMap::new(),
            cwd: cwd.into(),
            inherit_stderr: false,
        }
    }
}

/// Safely terminates a child process across Windows, Linux, and macOS.
///
/// 1. Checks if the child already exited via `try_wait()`.
/// 2. If not, waits up to `grace_period` for clean exit.
/// 3. If still running, forcefully terminates the child, handling platform-specific error quirks.
/// 4. Waits for the child and joins the reader thread.
///
/// Termination covers the whole process tree the child may have grown:
/// on Windows the child is assigned to a kill-on-close Job at spawn;
/// on Unix the child starts as a process-group leader and the group is signalled.
/// Either way a wedged child (or a parent that died without `close`) leaves no orphans.
pub fn terminate_child(
    child: &mut Child,
    reader: Option<JoinHandle<()>>,
    grace_period: Duration,
) -> io::Result<()> {
    if child.try_wait()?.is_none() {
        let deadline = Instant::now() + grace_period;
        let mut exited = false;
        while Instant::now() < deadline {
            if child.try_wait()?.is_some() {
                exited = true;
                break;
            }
            thread::sleep(Duration::from_millis(10));
        }
        if !exited {
            force_kill(child)?;
        }
    }
    let _ = child.wait();
    join_reader(reader, Duration::from_secs(2));
    Ok(())
}

/// Join the stdout reader without hanging Drop forever: grandchildren can
/// inherit the stdout pipe and hold it open after the direct child dies
/// (observed: 29s Drop on Windows). Abandoned readers exit on EOF.
fn join_reader(reader: Option<JoinHandle<()>>, timeout: Duration) {
    let Some(handle) = reader else { return };
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if handle.is_finished() {
            let _ = handle.join();
            return;
        }
        thread::sleep(Duration::from_millis(10));
    }
    // Still blocked on an inherited pipe: detach. It exits when the pipe
    // closes (process-group kill on Unix, Job close on Windows). Never block
    // Drop/shutdown on it.
}

/// Forcefully terminate a (possibly wedged) child without blocking.
/// Always terminates the direct child; additionally signals the whole
/// process group when the child leads one (our own spawn path calls setsid).
/// Group-signal failure must never skip the direct kill: a child spawned
/// without setsid (e.g. the shared ACP process) is not a group leader, and
/// `killpg` on its pid returns ESRCH even though the child is alive.
fn force_kill(child: &mut Child) -> io::Result<()> {
    #[cfg(unix)]
    {
        let pgid = child.id() as i32;
        if libc_killpg(pgid, 0) == 0 {
            let _ = libc_killpg(pgid, 9);
        }
    }
    match child.kill() {
        Ok(()) => Ok(()),
        // On Windows, killing an already exited process may return InvalidInput or PermissionDenied
        Err(err) if err.kind() == io::ErrorKind::InvalidInput => Ok(()),
        Err(err) if err.kind() == io::ErrorKind::PermissionDenied => Ok(()),
        Err(err) => Err(err),
    }
}

#[cfg(unix)]
unsafe extern "C" {
    /// Minimal libc surface (no new dependency): group signalling only.
    /// `sig == 0` performs existence check without delivering.
    #[link_name = "killpg"]
    safe fn libc_killpg(pgrp: i32, sig: i32) -> i32;
    /// Minimal libc surface (no new dependency): new process-group leader.
    #[link_name = "setsid"]
    safe fn libc_setsid() -> i32;
    /// Minimal libc surface (no new dependency): liveness probe for one pid.
    /// `sig == 0` performs existence check without delivering.
    #[cfg(test)]
    #[link_name = "kill"]
    safe fn libc_kill(pid: i32, sig: i32) -> i32;
}

const STDERR_RING_CAPACITY: usize = 16 * 1024;

/// Bounded ring buffer capturing the trailing bytes of a contained child's stderr.
#[derive(Clone, Default)]
pub struct StderrTail {
    inner: Arc<StderrBufferState>,
}

#[derive(Default)]
struct StderrBufferState {
    bytes: Mutex<VecDeque<u8>>,
    finished: Mutex<bool>,
    finished_cv: Condvar,
}

impl StderrTail {
    fn push_chunk(&self, chunk: &[u8]) {
        let mut guard = self
            .inner
            .bytes
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let overflow = (guard.len() + chunk.len()).saturating_sub(STDERR_RING_CAPACITY);
        for _ in 0..overflow.min(guard.len()) {
            guard.pop_front();
        }
        let start = chunk.len().saturating_sub(STDERR_RING_CAPACITY);
        guard.extend(&chunk[start..]);
    }

    fn mark_finished(&self) {
        let mut finished = self
            .inner
            .finished
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        *finished = true;
        self.inner.finished_cv.notify_all();
    }

    /// Returns the non-empty trailing stderr text, waiting briefly for the stderr reader to drain on exit.
    pub fn snapshot_settled(&self, wait: Duration) -> Option<String> {
        let deadline = Instant::now() + wait;
        let mut finished = self
            .inner
            .finished
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        while !*finished {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }
            let (guard, timeout) = self
                .inner
                .finished_cv
                .wait_timeout(finished, remaining)
                .unwrap_or_else(|poison| poison.into_inner());
            finished = guard;
            if timeout.timed_out() {
                break;
            }
        }
        drop(finished);
        self.snapshot()
    }

    /// Returns the non-empty trailing stderr text captured so far.
    pub fn snapshot(&self) -> Option<String> {
        let guard = self
            .inner
            .bytes
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if guard.is_empty() {
            return None;
        }
        let bytes: Vec<u8> = guard.iter().copied().collect();
        let text = String::from_utf8_lossy(&bytes).trim().to_string();
        if text.is_empty() { None } else { Some(text) }
    }
}

fn spawn_stderr_reader(stderr: ChildStderr, tail: StderrTail) -> io::Result<JoinHandle<()>> {
    thread::Builder::new()
        .name("agentpools-transport-stderr".into())
        .spawn(move || {
            let mut reader = stderr;
            let mut buf = [0_u8; 2048];
            loop {
                match reader.read(&mut buf) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => tail.push_chunk(&buf[..n]),
                }
            }
            tail.mark_finished();
        })
}

/// Child process with unified OS process-tree containment and bounded stderr capture.
pub struct ContainedChild {
    stdin: Option<ChildStdin>,
    stdout: Option<ChildStdout>,
    child: Child,
    stderr_tail: StderrTail,
    stderr_reader: Option<JoinHandle<()>>,
    process_id: u32,
    /// Windows containment: open until drop so wedged grandchildren die with us.
    #[cfg(windows)]
    job: Option<WindowsJob>,
}

impl ContainedChild {
    /// Spawns a child process inside an isolated OS process group / kill-on-close Job.
    pub fn spawn(config: &ProcessConfig) -> Result<Self, TransportError> {
        let mut command = Command::new(&config.program);
        command
            .args(&config.args)
            .current_dir(&config.cwd)
            .envs(&config.env)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(if config.inherit_stderr {
                Stdio::inherit()
            } else {
                Stdio::piped()
            });

        // Unix: own process group so `force_kill` reaps grandchildren too.
        #[cfg(unix)]
        unsafe {
            command.pre_exec(|| {
                if libc_setsid() == -1 {
                    return Err(io::Error::last_os_error());
                }
                Ok(())
            });
        }

        let mut child = command.spawn().map_err(TransportError::Spawn)?;

        // Assign Windows Job containment immediately so even early setup errors reap the tree.
        #[cfg(windows)]
        let job = {
            use std::os::windows::io::AsRawHandle;
            WindowsJob::contain(child.as_raw_handle())
        };

        let Some(stdin) = child.stdin.take() else {
            let _ = force_kill(&mut child);
            let _ = child.wait();
            return Err(TransportError::Protocol("missing child stdin pipe".into()));
        };
        let Some(stdout) = child.stdout.take() else {
            let _ = force_kill(&mut child);
            let _ = child.wait();
            return Err(TransportError::Protocol("missing child stdout pipe".into()));
        };

        let stderr_tail = StderrTail::default();
        let stderr_reader = if config.inherit_stderr {
            stderr_tail.mark_finished();
            None
        } else if let Some(stderr) = child.stderr.take() {
            Some(spawn_stderr_reader(stderr, stderr_tail.clone()).map_err(TransportError::Spawn)?)
        } else {
            stderr_tail.mark_finished();
            None
        };

        let process_id = child.id();
        Ok(Self {
            stdin: Some(stdin),
            stdout: Some(stdout),
            child,
            stderr_tail,
            stderr_reader,
            process_id,
            #[cfg(windows)]
            job,
        })
    }

    pub fn take_stdin(&mut self) -> Option<ChildStdin> {
        self.stdin.take()
    }

    pub fn take_stdout(&mut self) -> Option<ChildStdout> {
        self.stdout.take()
    }

    pub fn process_id(&self) -> u32 {
        self.process_id
    }

    pub fn has_job_containment(&self) -> bool {
        #[cfg(windows)]
        {
            self.job.is_some()
        }
        #[cfg(not(windows))]
        {
            true
        }
    }

    pub fn is_alive(&mut self) -> bool {
        matches!(self.child.try_wait(), Ok(None))
    }

    pub fn stderr_tail(&self) -> Option<String> {
        self.stderr_tail.snapshot()
    }

    pub fn stderr_tail_settled(&self, wait: Duration) -> Option<String> {
        self.stderr_tail.snapshot_settled(wait)
    }

    pub fn stderr_tail_handle(&self) -> StderrTail {
        self.stderr_tail.clone()
    }

    /// Closes containment and terminates the child tree along with optional stdout reader.
    pub fn terminate(
        &mut self,
        reader: Option<JoinHandle<()>>,
        grace_period: Duration,
    ) -> io::Result<()> {
        let _ = self.stdin.take();
        // Windows: release containment first so kill-on-close reaps grandchildren
        // before we join readers (they may hold pipes open and stall the join).
        #[cfg(windows)]
        drop(self.job.take());
        let result = terminate_child(&mut self.child, reader, grace_period);
        join_reader(self.stderr_reader.take(), Duration::from_secs(2));
        result
    }
}

impl Drop for ContainedChild {
    fn drop(&mut self) {
        let _ = self.terminate(None, Duration::from_millis(500));
    }
}

/// Dedicated JSON-RPC/line-delimited stdio transport for a single child process.
pub struct JsonProcess {
    stdin: Option<ChildStdin>,
    child: ContainedChild,
    incoming: NotifyReceiver<Result<Value, String>>,
    pending: VecDeque<Value>,
    reader: Option<JoinHandle<()>>,
}

/// Windows Job Object with kill-on-close (no new dependency: hand-rolled FFI).
/// The child is assigned right after spawn; if the parent dies, crashes, or
/// never calls `close`, the OS reaps the whole tree. Assignment can fail
/// (e.g. nested-job conflict) — that only falls back to plain spawn.
#[cfg(windows)]
struct WindowsJob {
    handle: *mut core::ffi::c_void,
}

#[cfg(windows)]
mod win_job {
    use super::WindowsJob;

    type Handle = *mut core::ffi::c_void;
    type Dword = u32;
    type Bool = i32;

    #[repr(C)]
    struct BasicLimitInfo {
        per_process_user_time_limit: i64,
        per_job_user_time_limit: i64,
        limit_flags: Dword,
        minimum_working_set_size: usize,
        maximum_working_set_size: usize,
        active_process_limit: Dword,
        affinity: usize,
        priority_class: Dword,
        scheduling_class: Dword,
    }

    #[repr(C)]
    struct IoCounters {
        read_operation_count: u64,
        write_operation_count: u64,
        other_operation_count: u64,
        read_transfer_count: u64,
        write_transfer_count: u64,
        other_transfer_count: u64,
    }

    #[repr(C)]
    struct ExtendedLimitInfo {
        basic: BasicLimitInfo,
        io: IoCounters,
        process_memory_limit: usize,
        job_memory_limit: usize,
        peak_process_memory_used: usize,
        peak_job_memory_used: usize,
    }

    const JOB_OBJECT_EXTENDED_LIMIT_INFORMATION: Dword = 9;
    const JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE: Dword = 0x2000;

    // ABI locks: the OS validates buffer length exactly.
    const _: [(); 48] = [(); size_of::<IoCounters>()];
    #[cfg(target_pointer_width = "64")]
    const _: [(); 64] = [(); size_of::<BasicLimitInfo>()];
    #[cfg(target_pointer_width = "64")]
    const _: [(); 144] = [(); size_of::<ExtendedLimitInfo>()];
    #[cfg(target_pointer_width = "32")]
    const _: [(); 48] = [(); size_of::<BasicLimitInfo>()];
    #[cfg(target_pointer_width = "32")]
    const _: [(); 112] = [(); size_of::<ExtendedLimitInfo>()];

    unsafe extern "system" {
        fn CreateJobObjectW(attributes: *const core::ffi::c_void, name: *const u16) -> Handle;
        fn SetInformationJobObject(
            job: Handle,
            info_class: Dword,
            info: *const core::ffi::c_void,
            info_len: Dword,
        ) -> Bool;
        fn AssignProcessToJobObject(job: Handle, process: Handle) -> Bool;
        fn CloseHandle(object: Handle) -> Bool;
    }

    impl WindowsJob {
        pub(super) fn contain(process: Handle) -> Option<Self> {
            // SAFETY: null security attributes and unnamed job object are valid Win32 inputs.
            let job = unsafe { CreateJobObjectW(core::ptr::null(), core::ptr::null()) };
            if job.is_null() {
                return None;
            }
            let info = ExtendedLimitInfo {
                basic: BasicLimitInfo {
                    per_process_user_time_limit: 0,
                    per_job_user_time_limit: 0,
                    limit_flags: JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
                    minimum_working_set_size: 0,
                    maximum_working_set_size: 0,
                    active_process_limit: 0,
                    affinity: 0,
                    priority_class: 0,
                    scheduling_class: 0,
                },
                io: IoCounters {
                    read_operation_count: 0,
                    write_operation_count: 0,
                    other_operation_count: 0,
                    read_transfer_count: 0,
                    write_transfer_count: 0,
                    other_transfer_count: 0,
                },
                process_memory_limit: 0,
                job_memory_limit: 0,
                peak_process_memory_used: 0,
                peak_job_memory_used: 0,
            };
            // Best-effort containment: nested-job conflicts fall back to plain spawn.
            // SAFETY: `job` is a live handle and `&raw const info` points to an initialized
            // `ExtendedLimitInfo` whose exact size matches `JOB_OBJECT_EXTENDED_LIMIT_INFORMATION`.
            if unsafe {
                SetInformationJobObject(
                    job,
                    JOB_OBJECT_EXTENDED_LIMIT_INFORMATION,
                    (&raw const info).cast(),
                    size_of::<ExtendedLimitInfo>() as Dword,
                )
            } == 0
            {
                // SAFETY: `job` is a valid owned Win32 handle.
                unsafe { CloseHandle(job) };
                return None;
            }
            // SAFETY: `job` and `process` are live Win32 handles.
            if unsafe { AssignProcessToJobObject(job, process) } == 0 {
                // SAFETY: `job` is a valid owned Win32 handle.
                unsafe { CloseHandle(job) };
                return None;
            }
            Some(Self { handle: job })
        }
    }

    impl Drop for WindowsJob {
        fn drop(&mut self) {
            // SAFETY: `self.handle` is owned exclusively by `WindowsJob` and closed once on drop.
            unsafe { CloseHandle(self.handle) };
        }
    }

    // Handles are only closed on drop; never shared across threads unsafely.
    unsafe impl Send for WindowsJob {}
}

/// Maximum length of a single line-delimited JSON message read from child stdout.
pub const MAX_JSON_LINE_BYTES: usize = 16 * 1024 * 1024;
const CHANNEL_CAPACITY: usize = 4096;

/// Payload pushed to shared-process request waiters and session event streams.
pub type SharedIncoming = Result<Value, String>;

/// Error returned by [`NotifyReceiver::recv_until`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotifyRecvError {
    Timeout,
    Cancelled,
    Disconnected,
}

/// Error returned by [`NotifyReceiver::try_recv`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotifyTryRecvError {
    Empty,
    Disconnected,
}

/// Error returned by [`NotifySender::try_send`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotifyTrySendError<T> {
    Full(T),
    Disconnected(T),
}

struct NotifyQueue<T> {
    items: VecDeque<T>,
    closed: bool,
    senders: usize,
    capacity: usize,
    signal: Option<WakeSignal>,
}

/// Bounded sender backed by a `Condvar` and optional [`WakeSignal`].
pub struct NotifySender<T> {
    inner: Arc<(Mutex<NotifyQueue<T>>, Condvar)>,
}

/// Bounded receiver supporting cancellation-aware waits without polling.
pub struct NotifyReceiver<T> {
    inner: Arc<(Mutex<NotifyQueue<T>>, Condvar)>,
}

impl<T> fmt::Debug for NotifyReceiver<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NotifyReceiver").finish_non_exhaustive()
    }
}

pub fn notify_channel<T>(capacity: usize) -> (NotifySender<T>, NotifyReceiver<T>) {
    notify_channel_with_signal(capacity, None)
}

pub fn notify_channel_with_signal<T>(
    capacity: usize,
    signal: Option<WakeSignal>,
) -> (NotifySender<T>, NotifyReceiver<T>) {
    let inner = Arc::new((
        Mutex::new(NotifyQueue {
            items: VecDeque::new(),
            closed: false,
            senders: 1,
            capacity: capacity.max(1),
            signal,
        }),
        Condvar::new(),
    ));
    (
        NotifySender {
            inner: Arc::clone(&inner),
        },
        NotifyReceiver { inner },
    )
}

impl<T> Clone for NotifySender<T> {
    fn clone(&self) -> Self {
        let (lock, _) = &*self.inner;
        let mut queue = lock.lock().unwrap_or_else(|error| error.into_inner());
        queue.senders += 1;
        drop(queue);
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<T> Drop for NotifySender<T> {
    fn drop(&mut self) {
        let signal = {
            let (lock, cv) = &*self.inner;
            let mut queue = lock.lock().unwrap_or_else(|error| error.into_inner());
            queue.senders = queue.senders.saturating_sub(1);
            if queue.senders == 0 {
                queue.closed = true;
                cv.notify_all();
                queue.signal.clone()
            } else {
                None
            }
        };
        if let Some(signal) = signal {
            signal.notify();
        }
    }
}

impl<T> NotifySender<T> {
    pub fn send(&self, item: T) -> Result<(), T> {
        let signal = {
            let (lock, cv) = &*self.inner;
            let mut queue = lock.lock().unwrap_or_else(|error| error.into_inner());
            while queue.items.len() >= queue.capacity && !queue.closed {
                queue = cv.wait(queue).unwrap_or_else(|error| error.into_inner());
            }
            if queue.closed {
                return Err(item);
            }
            queue.items.push_back(item);
            cv.notify_all();
            queue.signal.clone()
        };
        if let Some(signal) = signal {
            signal.notify();
        }
        Ok(())
    }

    pub fn try_send(&self, item: T) -> Result<(), NotifyTrySendError<T>> {
        let signal = {
            let (lock, cv) = &*self.inner;
            let mut queue = lock.lock().unwrap_or_else(|error| error.into_inner());
            if queue.closed {
                return Err(NotifyTrySendError::Disconnected(item));
            }
            if queue.items.len() >= queue.capacity {
                return Err(NotifyTrySendError::Full(item));
            }
            queue.items.push_back(item);
            cv.notify_all();
            queue.signal.clone()
        };
        if let Some(signal) = signal {
            signal.notify();
        }
        Ok(())
    }
}

impl<T: Send + 'static> NotifyReceiver<T> {
    pub fn try_recv(&self) -> Result<T, NotifyTryRecvError> {
        let (lock, cv) = &*self.inner;
        let mut queue = lock.lock().unwrap_or_else(|error| error.into_inner());
        if let Some(item) = queue.items.pop_front() {
            cv.notify_all();
            return Ok(item);
        }
        if queue.closed {
            Err(NotifyTryRecvError::Disconnected)
        } else {
            Err(NotifyTryRecvError::Empty)
        }
    }

    pub fn recv_until(
        &self,
        deadline: Instant,
        cancellation: Option<&CancellationToken>,
    ) -> Result<T, NotifyRecvError> {
        let _reg = cancellation.map(|token| {
            let target = Arc::clone(&self.inner);
            token.register(move || {
                let (lock, cv) = &*target;
                let _guard = lock.lock().unwrap_or_else(|error| error.into_inner());
                cv.notify_all();
            })
        });
        let (lock, cv) = &*self.inner;
        let mut queue = lock.lock().unwrap_or_else(|error| error.into_inner());
        loop {
            if cancellation.is_some_and(CancellationToken::is_cancelled) {
                return Err(NotifyRecvError::Cancelled);
            }
            if let Some(item) = queue.items.pop_front() {
                cv.notify_all();
                return Ok(item);
            }
            if queue.closed {
                return Err(NotifyRecvError::Disconnected);
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(NotifyRecvError::Timeout);
            }
            let (guard, _) = cv
                .wait_timeout(queue, remaining)
                .unwrap_or_else(|error| error.into_inner());
            queue = guard;
        }
    }
}

impl<T> Drop for NotifyReceiver<T> {
    fn drop(&mut self) {
        let (lock, cv) = &*self.inner;
        let mut queue = lock.lock().unwrap_or_else(|error| error.into_inner());
        queue.closed = true;
        queue.items.clear();
        cv.notify_all();
    }
}

fn read_bounded_line(
    reader: &mut impl BufRead,
    out: &mut String,
    max_bytes: usize,
) -> Result<usize, String> {
    out.clear();
    let mut bytes = Vec::new();
    loop {
        let available = match reader.fill_buf() {
            Ok(buf) => buf,
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(format!("reading child stdout: {err}")),
        };
        if available.is_empty() {
            break;
        }
        let newline_pos = available.iter().position(|&b| b == b'\n');
        let take = newline_pos.map_or(available.len(), |pos| pos + 1);
        if bytes.len().saturating_add(take) > max_bytes {
            reader.consume(take);
            return Err(format!(
                "JSON line exceeded maximum length ({max_bytes} bytes)"
            ));
        }
        bytes.extend_from_slice(&available[..take]);
        reader.consume(take);
        if newline_pos.is_some() {
            break;
        }
    }
    let len = bytes.len();
    if len == 0 {
        return Ok(0);
    }
    *out = String::from_utf8(bytes)
        .map_err(|err| format!("reading child stdout: invalid UTF-8: {err}"))?;
    Ok(len)
}

impl JsonProcess {
    pub fn spawn(config: &ProcessConfig) -> Result<Self, TransportError> {
        let mut child = ContainedChild::spawn(config)?;
        let stdin = child
            .take_stdin()
            .ok_or_else(|| TransportError::Protocol("missing child stdin pipe".into()))?;
        let stdout = child
            .take_stdout()
            .ok_or_else(|| TransportError::Protocol("missing child stdout pipe".into()))?;

        let (sender, incoming) = notify_channel(CHANNEL_CAPACITY);
        let reader = thread::Builder::new()
            .name("agentpools-transport-reader".into())
            .spawn(move || {
                let mut reader = BufReader::new(stdout);
                let mut line = String::new();
                loop {
                    match read_bounded_line(&mut reader, &mut line, MAX_JSON_LINE_BYTES) {
                        Ok(0) => break,
                        Ok(_) => {
                            let trimmed = line.trim();
                            if trimmed.is_empty() {
                                continue;
                            }
                            let parsed = serde_json::from_str::<Value>(trimmed)
                                .map_err(|err| format!("invalid JSON record: {err}"));
                            if sender.send(parsed).is_err() {
                                break;
                            }
                        }
                        Err(err) => {
                            let _ = sender.send(Err(err));
                            break;
                        }
                    }
                }
            })
            .map_err(TransportError::Spawn)?;

        Ok(Self {
            stdin: Some(stdin),
            child,
            incoming,
            pending: VecDeque::new(),
            reader: Some(reader),
        })
    }

    pub fn process_id(&self) -> u32 {
        self.child.process_id()
    }

    fn enrich_protocol_error(&self, message: impl Into<String>) -> TransportError {
        let message = message.into();
        match self.child.stderr_tail_settled(Duration::from_millis(50)) {
            Some(stderr) => TransportError::Protocol(format!("{message}; stderr: {stderr}")),
            None => TransportError::Protocol(message),
        }
    }

    pub fn send(&mut self, message: &Value) -> Result<(), TransportError> {
        let stdin = self
            .stdin
            .as_mut()
            .ok_or_else(|| TransportError::Protocol("transport stdin is closed".into()))?;
        serde_json::to_writer(&mut *stdin, message)
            .map_err(|err| TransportError::Protocol(format!("encoding request failed: {err}")))?;
        stdin.write_all(b"\n").map_err(TransportError::Io)?;
        stdin.flush().map_err(TransportError::Io)
    }

    /// Read any incoming message within the given duration.
    /// Returns `None` if timeout expires without a message.
    pub fn receive(&mut self, timeout: Duration) -> Result<Option<Value>, TransportError> {
        if let Some(msg) = self.pending.pop_front() {
            return Ok(Some(msg));
        }
        if timeout.is_zero() {
            return match self.incoming.try_recv() {
                Ok(Ok(msg)) => Ok(Some(msg)),
                Ok(Err(err)) => Err(self.enrich_protocol_error(err)),
                Err(NotifyTryRecvError::Empty) => Ok(None),
                Err(NotifyTryRecvError::Disconnected) => {
                    Err(self.enrich_protocol_error("process stdout closed"))
                }
            };
        }
        match self.incoming.recv_until(Instant::now() + timeout, None) {
            Ok(Ok(msg)) => Ok(Some(msg)),
            Ok(Err(err)) => Err(self.enrich_protocol_error(err)),
            Err(NotifyRecvError::Timeout | NotifyRecvError::Cancelled) => Ok(None),
            Err(NotifyRecvError::Disconnected) => {
                Err(self.enrich_protocol_error("process stdout closed"))
            }
        }
    }

    /// Read the next event, prioritizing pending queued items, with cancellation support.
    pub fn next_event(
        &mut self,
        deadline: Instant,
        cancellation: &CancellationToken,
    ) -> Result<Value, TransportError> {
        if cancellation.is_cancelled() {
            return Err(TransportError::Cancelled);
        }
        if let Some(msg) = self.pending.pop_front() {
            return Ok(msg);
        }
        self.receive_fresh(deadline, Some(cancellation))
    }

    /// Blocks until a new message arrives from the child stdout, respecting deadline and cancellation.
    pub fn receive_fresh(
        &mut self,
        deadline: Instant,
        cancellation: Option<&CancellationToken>,
    ) -> Result<Value, TransportError> {
        match self.incoming.recv_until(deadline, cancellation) {
            Ok(Ok(msg)) => Ok(msg),
            Ok(Err(err)) => Err(self.enrich_protocol_error(err)),
            Err(NotifyRecvError::Timeout) => Err(TransportError::Timeout),
            Err(NotifyRecvError::Cancelled) => Err(TransportError::Cancelled),
            Err(NotifyRecvError::Disconnected) => {
                Err(self.enrich_protocol_error("process stdout closed"))
            }
        }
    }

    /// Await a response matching `id`, queuing intermediate notifications.
    pub fn response(
        &mut self,
        id: u64,
        deadline: Instant,
        cancellation: Option<&CancellationToken>,
    ) -> Result<Value, TransportError> {
        loop {
            let message = self.receive_fresh(deadline, cancellation)?;
            if message.get("id").and_then(Value::as_u64) == Some(id) {
                if let Some(error) = message.get("error") {
                    return Err(TransportError::Remote(error.to_string()));
                }
                return message
                    .get("result")
                    .cloned()
                    .ok_or_else(|| TransportError::Protocol("response has no result".into()));
            }
            self.pending.push_back(message);
            if self.pending.len() > 4096 {
                return Err(TransportError::Protocol("too many pending events".into()));
            }
        }
    }

    /// Closes stdin (sending EOF to process), then waits up to `grace_period` before force killing.
    pub fn close(&mut self) -> Result<(), TransportError> {
        self.stdin.take();
        self.child
            .terminate(self.reader.take(), Duration::from_millis(500))
            .map_err(TransportError::Io)
    }

    /// Terminate immediately with custom grace period.
    pub fn terminate(&mut self, grace_period: Duration) -> Result<(), TransportError> {
        self.stdin.take();
        self.child
            .terminate(self.reader.take(), grace_period)
            .map_err(TransportError::Io)
    }
}

impl Drop for JsonProcess {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

/// Shared line-delimited JSON stdio process that multiplexes RPC requests and
/// session-scoped notifications/requests over one child process.
pub struct SharedJsonProcess {
    stdin: Mutex<ChildStdin>,
    child: Mutex<ContainedChild>,
    stderr: StderrTail,
    alive: AtomicBool,
    next_id: AtomicU64,
    pending: Mutex<HashMap<u64, NotifySender<SharedIncoming>>>,
    sessions: Mutex<HashMap<String, NotifySender<SharedIncoming>>>,
    reader: Mutex<Option<JoinHandle<()>>>,
    process_id: u32,
    route_key: fn(&Value) -> Option<&str>,
    on_unrouted: Option<fn(&SharedJsonProcess, &Value)>,
}

/// In-flight RPC waiter registered on a [`SharedJsonProcess`].
/// Dropping it removes its pending entry so timeouts/errors never leak slots.
pub struct PendingRequest {
    process: Arc<SharedJsonProcess>,
    id: u64,
    receiver: NotifyReceiver<SharedIncoming>,
}

impl PendingRequest {
    pub fn try_recv(&self) -> Result<SharedIncoming, NotifyTryRecvError> {
        self.receiver.try_recv()
    }

    pub fn recv_until(
        &self,
        deadline: Instant,
        cancellation: Option<&CancellationToken>,
    ) -> Result<SharedIncoming, NotifyRecvError> {
        self.receiver.recv_until(deadline, cancellation)
    }
}

impl Drop for PendingRequest {
    fn drop(&mut self) {
        self.process
            .pending
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .remove(&self.id);
    }
}

impl SharedJsonProcess {
    pub fn spawn(
        config: &ProcessConfig,
        reader_thread_name: &str,
        route_key: fn(&Value) -> Option<&str>,
        on_unrouted: Option<fn(&SharedJsonProcess, &Value)>,
    ) -> Result<Arc<Self>, TransportError> {
        let mut child = ContainedChild::spawn(config)?;
        let stdin = child
            .take_stdin()
            .ok_or_else(|| TransportError::Protocol("missing child stdin pipe".into()))?;
        let stdout = child
            .take_stdout()
            .ok_or_else(|| TransportError::Protocol("missing child stdout pipe".into()))?;
        let process_id = child.process_id();
        let stderr = child.stderr_tail_handle();
        let process = Arc::new(Self {
            stdin: Mutex::new(stdin),
            child: Mutex::new(child),
            stderr,
            alive: AtomicBool::new(true),
            next_id: AtomicU64::new(1),
            pending: Mutex::new(HashMap::new()),
            sessions: Mutex::new(HashMap::new()),
            reader: Mutex::new(None),
            process_id,
            route_key,
            on_unrouted,
        });
        let weak = Arc::downgrade(&process);
        let reader = thread::Builder::new()
            .name(reader_thread_name.into())
            .spawn(move || read_shared_messages(stdout, weak))
            .map_err(TransportError::Spawn)?;
        *process
            .reader
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = Some(reader);
        Ok(process)
    }

    pub fn process_id(&self) -> u32 {
        self.process_id
    }

    pub fn is_alive(&self) -> bool {
        if !self.alive.load(Ordering::Acquire) {
            return false;
        }
        if let Ok(mut child) = self.child.try_lock()
            && !child.is_alive()
        {
            self.alive.store(false, Ordering::Release);
            return false;
        }
        true
    }

    pub fn register_session(
        &self,
        session_id: &str,
    ) -> Result<NotifyReceiver<SharedIncoming>, TransportError> {
        self.register_session_with_signal(session_id, None)
    }

    pub fn register_session_with_signal(
        &self,
        session_id: &str,
        signal: Option<WakeSignal>,
    ) -> Result<NotifyReceiver<SharedIncoming>, TransportError> {
        let (sender, receiver) = notify_channel_with_signal(CHANNEL_CAPACITY, signal);
        let mut sessions = self
            .sessions
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if sessions.contains_key(session_id) {
            return Err(TransportError::Protocol(format!(
                "process reused active session id {session_id}"
            )));
        }
        sessions.insert(session_id.to_string(), sender);
        Ok(receiver)
    }

    pub fn unregister_session(&self, session_id: &str) {
        self.sessions
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .remove(session_id);
    }

    pub fn send(&self, message: &Value) -> Result<(), TransportError> {
        let mut stdin = self.stdin.lock().unwrap_or_else(|error| error.into_inner());
        serde_json::to_writer(&mut *stdin, message)
            .map_err(|err| TransportError::Protocol(format!("encoding request failed: {err}")))?;
        stdin.write_all(b"\n").map_err(TransportError::Io)?;
        stdin.flush().map_err(TransportError::Io)
    }

    pub fn next_request_id(&self) -> u64 {
        self.next_id.fetch_add(1, Ordering::Relaxed)
    }

    pub fn begin_request(self: &Arc<Self>) -> (u64, PendingRequest) {
        self.begin_request_with_signal(None)
    }

    pub fn begin_request_with_signal(
        self: &Arc<Self>,
        signal: Option<WakeSignal>,
    ) -> (u64, PendingRequest) {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (sender, receiver) = notify_channel_with_signal(1, signal);
        self.pending
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .insert(id, sender);
        (
            id,
            PendingRequest {
                process: Arc::clone(self),
                id,
                receiver,
            },
        )
    }

    fn dispatch(&self, message: Value) {
        if message.get("method").and_then(Value::as_str).is_some() {
            let key = (self.route_key)(&message).map(str::to_owned);
            let sender = key.as_deref().and_then(|key| {
                self.sessions
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .get(key)
                    .cloned()
            });
            if let Some(sender) = sender {
                match sender.try_send(Ok(message)) {
                    Ok(()) => {}
                    Err(NotifyTrySendError::Full(_)) | Err(NotifyTrySendError::Disconnected(_)) => {
                        if let Some(key) = key {
                            self.unregister_session(&key);
                        }
                    }
                }
            } else if let Some(on_unrouted) = self.on_unrouted {
                on_unrouted(self, &message);
            }
        } else if let Some(id) = message.get("id").and_then(Value::as_u64) {
            let sender = self
                .pending
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .remove(&id);
            if let Some(sender) = sender {
                let _ = sender.try_send(Ok(message));
            }
        }
    }

    fn fail_all(&self, error: String) {
        self.alive.store(false, Ordering::Release);
        let error = match self.stderr.snapshot_settled(Duration::from_millis(50)) {
            Some(stderr) => format!("{error}; stderr: {stderr}"),
            None => error,
        };
        let pending = std::mem::take(
            &mut *self
                .pending
                .lock()
                .unwrap_or_else(|poison| poison.into_inner()),
        );
        for sender in pending.into_values() {
            let _ = sender.try_send(Err(error.clone()));
        }
        let sessions = std::mem::take(
            &mut *self
                .sessions
                .lock()
                .unwrap_or_else(|poison| poison.into_inner()),
        );
        for sender in sessions.into_values() {
            let _ = sender.try_send(Err(error.clone()));
        }
    }
}

impl Drop for SharedJsonProcess {
    fn drop(&mut self) {
        let mut child = self.child.lock().unwrap_or_else(|error| error.into_inner());
        let reader = self
            .reader
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .take();
        let _ = child.terminate(reader, Duration::from_millis(500));
    }
}

fn read_shared_messages(stdout: impl Read, process: Weak<SharedJsonProcess>) {
    let mut reader = BufReader::new(stdout);
    let mut line = String::new();
    loop {
        match read_bounded_line(&mut reader, &mut line, MAX_JSON_LINE_BYTES) {
            Ok(0) => {
                if let Some(process) = process.upgrade() {
                    process.fail_all("process stdout closed".into());
                }
                break;
            }
            Ok(_) => {
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                match serde_json::from_str::<Value>(trimmed) {
                    Ok(message) => {
                        let Some(process) = process.upgrade() else {
                            break;
                        };
                        process.dispatch(message);
                    }
                    Err(error) => {
                        if let Some(process) = process.upgrade() {
                            process.fail_all(format!("invalid JSON record: {error}"));
                        }
                        break;
                    }
                }
            }
            Err(error) => {
                if let Some(process) = process.upgrade() {
                    process.fail_all(error);
                }
                break;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_process_config_creation() {
        let config = ProcessConfig::new("node", ".");
        assert_eq!(config.program, PathBuf::from("node"));
        assert_eq!(config.cwd, PathBuf::from("."));
        assert!(!config.inherit_stderr);
        assert!(config.args.is_empty());
        assert!(config.env.is_empty());
    }

    /// Portable sleeper config for lifecycle tests (no external tools assumed).
    #[cfg(test)]
    fn sleeper_config() -> ProcessConfig {
        let mut config = if cfg!(windows) {
            ProcessConfig::new("cmd", ".")
        } else {
            ProcessConfig::new("sleep", ".")
        };
        if cfg!(windows) {
            config.args = vec!["/C".into(), "ping -n 30 127.0.0.1 >nul".into()];
        } else {
            config.args = vec!["30".into()];
        }
        config
    }

    #[cfg(test)]
    fn pid_alive(pid: u32) -> bool {
        #[cfg(unix)]
        {
            libc_kill(pid as i32, 0) == 0
        }
        #[cfg(windows)]
        {
            // Query-then-close a process handle; null handle means gone.
            // SAFETY: `pid` is a plain integer process ID; handle validity is checked before use.
            let handle = unsafe { open_process(QUERY_LIMITED, 0, pid) };
            if handle.is_null() {
                return false;
            }
            let mut code: u32 = 0;
            // SAFETY: `handle` is non-null and `&mut code` points to a valid `u32`.
            let ok = unsafe { exit_code(handle, &mut code) } != 0;
            // SAFETY: `handle` is a valid Win32 handle opened above.
            unsafe { close_handle(handle) };
            ok && code == STILL_ACTIVE
        }
        #[cfg(not(any(unix, windows)))]
        {
            let _ = pid;
            true
        }
    }

    #[cfg(all(test, windows))]
    mod win_pid {
        pub(super) type Handle = *mut core::ffi::c_void;
        pub(super) const STILL_ACTIVE: u32 = 259;
        pub(super) const QUERY_LIMITED: u32 = 0x1000;
        unsafe extern "system" {
            #[link_name = "OpenProcess"]
            pub(super) fn open_process(access: u32, inherit: i32, pid: u32) -> Handle;
            #[link_name = "GetExitCodeProcess"]
            pub(super) fn exit_code(handle: Handle, code: *mut u32) -> i32;
            #[link_name = "CloseHandle"]
            pub(super) fn close_handle(handle: Handle) -> i32;
        }
    }

    #[cfg(all(test, windows))]
    use win_pid::{QUERY_LIMITED, STILL_ACTIVE, close_handle, exit_code, open_process};

    #[cfg(test)]
    fn wait_gone(pid: u32, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if !pid_alive(pid) {
                return true;
            }
            thread::sleep(Duration::from_millis(50));
        }
        !pid_alive(pid)
    }

    #[test]
    fn drop_without_close_leaves_no_orphan() {
        // Production spawn path (pipes + reader + containment), never closed.
        let process = JsonProcess::spawn(&sleeper_config()).expect("sleeper spawns");
        let pid = process.process_id();
        assert!(pid_alive(pid), "sleeper must be alive before drop");
        #[cfg(windows)]
        assert!(
            process.child.has_job_containment(),
            "job containment must be established at spawn"
        );
        // Never call close(): Drop alone must reap the child, fast: the
        // sleeper outlives any correct kill by an order of magnitude, so a
        // slow Drop means the kill path is vacuous.
        let started = Instant::now();
        drop(process);
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "Drop took {:?}, kill path looks vacuous",
            started.elapsed()
        );
        assert!(
            wait_gone(pid, Duration::from_secs(10)),
            "child {pid} survived Drop without close"
        );
    }

    #[test]
    fn terminate_child_kills_non_group_leader() {
        // Regression: a child spawned WITHOUT setsid (e.g. the shared ACP
        // process) is not a group leader, so killpg on its pid returns ESRCH
        // while it is still alive. terminate_child must still kill it instead
        // of hanging in wait() forever.
        let mut command = if cfg!(windows) {
            let mut command = Command::new("cmd");
            command.args(["/C", "ping -n 30 127.0.0.1 >nul"]);
            command
        } else {
            let mut command = Command::new("sleep");
            command.arg("30");
            command
        };
        command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        let mut child = command.spawn().expect("sleeper spawns");
        let pid = child.id();
        let started = Instant::now();
        terminate_child(&mut child, None, Duration::from_millis(500)).expect("terminate works");
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "terminate_child hung or stalled: {:?}",
            started.elapsed()
        );
        assert!(!pid_alive(pid), "child {pid} survived terminate_child");
    }

    #[test]
    fn test_transport_error_display() {
        let err = TransportError::Protocol("test error".into());
        assert!(err.to_string().contains("test error"));
        let err = TransportError::Cancelled;
        assert_eq!(err.to_string(), "operation cancelled");
    }

    #[test]
    fn bounded_stderr_capture_enriches_eof_errors() {
        let mut config = if cfg!(windows) {
            let mut c = ProcessConfig::new("cmd", ".");
            c.args = vec!["/C".into(), "echo boom-tail 1>&2 & exit 1".into()];
            c
        } else {
            let mut c = ProcessConfig::new("sh", ".");
            c.args = vec!["-c".into(), "echo boom-tail >&2; exit 1".into()];
            c
        };
        config.inherit_stderr = false;
        let mut process = JsonProcess::spawn(&config).expect("process spawns");
        let err = process
            .receive_fresh(Instant::now() + Duration::from_secs(5), None)
            .expect_err("exiting process should produce stdout EOF error");
        let msg = err.to_string();
        assert!(msg.contains("process stdout closed"), "unexpected: {msg}");
        assert!(msg.contains("boom-tail"), "expected stderr tail in: {msg}");

        // Ring buffer stays bounded at 16 KiB while preserving the newest tail.
        let tail = StderrTail::default();
        let older = vec![b'A'; 20 * 1024];
        let newer = b"FINAL_TAIL_MARKER\n";
        tail.push_chunk(&older);
        tail.push_chunk(newer);
        let guard = tail.inner.bytes.lock().unwrap();
        assert_eq!(guard.len(), STDERR_RING_CAPACITY);
        drop(guard);
        let snap = tail.snapshot().expect("snapshot present");
        assert!(snap.ends_with("FINAL_TAIL_MARKER"));
    }

    #[test]
    fn read_bounded_line_enforces_limit_and_handles_eof() {
        let mut cursor = BufReader::new(io::Cursor::new(b"{\"ok\":1}\nsecond\n".as_slice()));
        let mut out = String::new();
        assert_eq!(read_bounded_line(&mut cursor, &mut out, 64).unwrap(), 9);
        assert_eq!(out, "{\"ok\":1}\n");
        assert_eq!(read_bounded_line(&mut cursor, &mut out, 64).unwrap(), 7);
        assert_eq!(out, "second\n");
        assert_eq!(read_bounded_line(&mut cursor, &mut out, 64).unwrap(), 0);

        let oversized = vec![b'x'; 128];
        let mut over_cursor = BufReader::new(io::Cursor::new(oversized));
        let err = read_bounded_line(&mut over_cursor, &mut out, 64).unwrap_err();
        assert!(err.contains("maximum length (64 bytes)"), "got: {err}");
    }

    #[test]
    fn shared_process_rejects_duplicate_session_and_cleans_pending_on_drop() {
        let process = SharedJsonProcess::spawn(
            &sleeper_config(),
            "agentpools-test-shared-reader",
            |msg| msg.pointer("/params/sessionId").and_then(Value::as_str),
            None,
        )
        .expect("sleeper spawns");

        let _rx = process
            .register_session("s1")
            .expect("first registration succeeds");
        let dup_err = process
            .register_session("s1")
            .expect_err("duplicate session must fail");
        assert!(dup_err.to_string().contains("reused active session id"));

        let id1 = process.next_request_id();
        let (id, pending) = process.begin_request();
        let id2 = process.next_request_id();
        assert_ne!(id1, id);
        assert_ne!(id, id2);
        assert_ne!(id1, id2);
        assert!(process.pending.lock().unwrap().contains_key(&id));
        drop(pending);
        assert!(!process.pending.lock().unwrap().contains_key(&id));

        process.unregister_session("s1");
    }
}
