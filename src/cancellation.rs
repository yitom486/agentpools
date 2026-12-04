use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

type CancelHook = Box<dyn Fn(&CancellationToken) + Send + Sync>;

#[derive(Default)]
struct State {
    cancelled: AtomicBool,
    on_cancel: Option<CancelHook>,
}

/// Cooperative cancellation shared by a caller and the active session.
#[derive(Clone, Default)]
pub struct CancellationToken(Arc<State>);

impl CancellationToken {
    pub fn cancel(&self) {
        if !self.0.cancelled.swap(true, Ordering::AcqRel)
            && let Some(hook) = &self.0.on_cancel
        {
            hook(self);
        }
    }

    pub fn is_cancelled(&self) -> bool {
        self.0.cancelled.load(Ordering::Acquire)
    }

    pub(crate) fn with_hook(hook: impl Fn(&Self) + Send + Sync + 'static) -> Self {
        Self(Arc::new(State {
            on_cancel: Some(Box::new(hook)),
            ..State::default()
        }))
    }

    pub(crate) fn same_request(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}
