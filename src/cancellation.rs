use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

struct Inner {
    cancelled: AtomicBool,
    next_id: AtomicU64,
    callbacks: Mutex<HashMap<u64, Box<dyn Fn() + Send + 'static>>>,
}

/// Cooperative cancellation shared by a caller and the active session.
#[derive(Clone)]
pub struct CancellationToken {
    inner: Arc<Inner>,
}

impl Default for CancellationToken {
    fn default() -> Self {
        Self {
            inner: Arc::new(Inner {
                cancelled: AtomicBool::new(false),
                next_id: AtomicU64::new(1),
                callbacks: Mutex::new(HashMap::new()),
            }),
        }
    }
}

/// Unregisters a cancellation wake callback when dropped.
pub struct CancelRegistration {
    inner: Option<(Arc<Inner>, u64)>,
}

impl Drop for CancelRegistration {
    fn drop(&mut self) {
        if let Some((inner, id)) = self.inner.take()
            && let Ok(mut callbacks) = inner.callbacks.lock()
        {
            callbacks.remove(&id);
        }
    }
}

impl CancellationToken {
    pub fn cancel(&self) {
        let callbacks = {
            let mut guard = self
                .inner
                .callbacks
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            self.inner.cancelled.store(true, Ordering::Release);
            std::mem::take(&mut *guard)
        };
        for callback in callbacks.into_values() {
            callback();
        }
    }

    pub fn is_cancelled(&self) -> bool {
        self.inner.cancelled.load(Ordering::Acquire)
    }

    /// Registers a wakeup callback fired once when this token is cancelled.
    /// If already cancelled, invokes `wake` immediately before returning.
    pub fn register(&self, wake: impl Fn() + Send + 'static) -> CancelRegistration {
        let mut guard = self
            .inner
            .callbacks
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if self.inner.cancelled.load(Ordering::Acquire) {
            drop(guard);
            wake();
            return CancelRegistration { inner: None };
        }
        let id = self.inner.next_id.fetch_add(1, Ordering::Relaxed);
        guard.insert(id, Box::new(wake));
        CancelRegistration {
            inner: Some((Arc::clone(&self.inner), id)),
        }
    }
}

/// Returns a child token cancelled immediately if any parent is cancelled.
pub fn child_linked(
    parents: &[&CancellationToken],
) -> (CancellationToken, Vec<CancelRegistration>) {
    let child = CancellationToken::default();
    let mut registrations = Vec::with_capacity(parents.len());
    for parent in parents {
        let child_clone = child.clone();
        registrations.push(parent.register(move || child_clone.cancel()));
    }
    (child, registrations)
}

/// Lightweight generation-counted `Condvar` signal for zero-polling waits.
#[derive(Clone, Default)]
pub struct WakeSignal {
    inner: Arc<(Mutex<u64>, Condvar)>,
}

impl WakeSignal {
    pub fn notify(&self) {
        let (lock, cv) = &*self.inner;
        let mut generation = lock.lock().unwrap_or_else(|error| error.into_inner());
        *generation = generation.wrapping_add(1);
        cv.notify_all();
    }

    pub fn generation(&self) -> u64 {
        let (lock, _) = &*self.inner;
        *lock.lock().unwrap_or_else(|error| error.into_inner())
    }

    pub fn wait_since(&self, seen: u64) {
        let (lock, cv) = &*self.inner;
        let mut generation = lock.lock().unwrap_or_else(|error| error.into_inner());
        while *generation == seen {
            generation = cv
                .wait(generation)
                .unwrap_or_else(|error| error.into_inner());
        }
    }

    pub fn wait_timeout_since(&self, seen: u64, timeout: Duration) {
        let (lock, cv) = &*self.inner;
        let generation = lock.lock().unwrap_or_else(|error| error.into_inner());
        if *generation == seen {
            let _ = cv.wait_timeout(generation, timeout);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{CancellationToken, WakeSignal, child_linked};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    #[test]
    fn register_fires_on_cancel_and_unregisters_on_drop() {
        let token = CancellationToken::default();
        let hits = Arc::new(AtomicUsize::new(0));

        let hits_dropped = Arc::clone(&hits);
        let reg_dropped = token.register(move || {
            hits_dropped.fetch_add(1, Ordering::SeqCst);
        });
        drop(reg_dropped);

        let hits_active = Arc::clone(&hits);
        let _reg_active = token.register(move || {
            hits_active.fetch_add(1, Ordering::SeqCst);
        });

        token.cancel();
        assert_eq!(hits.load(Ordering::SeqCst), 1);

        // Registering after cancel fires immediately.
        let hits_late = Arc::clone(&hits);
        let _reg_late = token.register(move || {
            hits_late.fetch_add(1, Ordering::SeqCst);
        });
        assert_eq!(hits.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn child_linked_propagates_parent_cancellation() {
        let p1 = CancellationToken::default();
        let p2 = CancellationToken::default();
        let (child, _regs) = child_linked(&[&p1, &p2]);
        assert!(!child.is_cancelled());
        p2.cancel();
        assert!(child.is_cancelled());
    }

    #[test]
    fn wake_signal_advances_generation_and_wakes_waiter() {
        let signal = WakeSignal::default();
        let seen = signal.generation();
        let signal_bg = signal.clone();
        let handle = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(15));
            signal_bg.notify();
        });
        signal.wait_timeout_since(seen, Duration::from_secs(2));
        assert_ne!(signal.generation(), seen);
        handle.join().unwrap();
    }
}
