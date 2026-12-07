//! Bounded, backpressure-aware streaming events for active agent turns.

use crate::CancellationToken;
use crate::activity::json_escape;
use std::collections::VecDeque;
use std::fmt::{self, Write as _};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

/// One real-time streaming event emitted while a turn is running.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamEvent {
    /// `turn_started` | `text_delta` | `thought_delta` | `tool_call` | `tool_call_update` | `usage` | `activity` | `turn_ended` | `cancelled`.
    pub kind: &'static str,
    /// Native turn or session identifier when known.
    pub turn_id: Option<String>,
    /// Incremental assistant text or reasoning chunk when applicable.
    pub text: Option<String>,
    /// Concise metadata (e.g. tool title, stop reason, or update kind).
    pub detail: Option<String>,
    /// Pre-serialized valid JSON payload (e.g. token usage metrics).
    pub data_json: Option<String>,
    /// Unix millis when recorded.
    pub at_ms: u64,
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}

impl StreamEvent {
    pub fn new(kind: &'static str, turn_id: Option<String>) -> Self {
        Self {
            kind,
            turn_id,
            text: None,
            detail: None,
            data_json: None,
            at_ms: now_ms(),
        }
    }

    pub fn turn_started(turn_id: Option<String>) -> Self {
        Self::new("turn_started", turn_id)
    }

    pub fn text_delta(turn_id: Option<String>, text: impl Into<String>) -> Self {
        let mut event = Self::new("text_delta", turn_id);
        event.text = Some(text.into());
        event
    }

    pub fn thought_delta(turn_id: Option<String>, text: impl Into<String>) -> Self {
        let mut event = Self::new("thought_delta", turn_id);
        event.text = Some(text.into());
        event
    }

    pub fn tool_call(
        turn_id: Option<String>,
        kind: &'static str,
        detail: impl Into<String>,
    ) -> Self {
        let mut event = Self::new(kind, turn_id);
        let detail = detail.into();
        if !detail.is_empty() {
            event.detail = Some(detail);
        }
        event
    }

    pub fn usage_json(turn_id: Option<String>, data_json: impl Into<String>) -> Self {
        let mut event = Self::new("usage", turn_id);
        event.data_json = Some(data_json.into());
        event
    }

    pub fn activity(turn_id: Option<String>, detail: impl Into<String>) -> Self {
        let mut event = Self::new("activity", turn_id);
        let detail = detail.into();
        if !detail.is_empty() {
            event.detail = Some(detail);
        }
        event
    }

    pub fn turn_ended(turn_id: Option<String>, detail: Option<String>) -> Self {
        let mut event = Self::new("turn_ended", turn_id);
        event.detail = detail.filter(|value| !value.is_empty());
        event
    }

    pub fn cancelled(turn_id: Option<String>) -> Self {
        Self::new("cancelled", turn_id)
    }

    pub fn to_json_string(&self) -> String {
        let mut out = String::with_capacity(96);
        out.push_str("{\"kind\":\"");
        out.push_str(&json_escape(self.kind));
        out.push_str("\",\"turnId\":");
        match self.turn_id.as_deref() {
            Some(turn_id) => {
                out.push('"');
                out.push_str(&json_escape(turn_id));
                out.push('"');
            }
            None => out.push_str("null"),
        }
        if let Some(text) = self.text.as_deref() {
            out.push_str(",\"text\":\"");
            out.push_str(&json_escape(text));
            out.push('"');
        }
        if let Some(detail) = self.detail.as_deref() {
            out.push_str(",\"detail\":\"");
            out.push_str(&json_escape(detail));
            out.push('"');
        }
        if let Some(data_json) = self.data_json.as_deref() {
            out.push_str(",\"data\":");
            out.push_str(data_json);
        }
        let _ = write!(out, ",\"atMs\":{}}}", self.at_ms);
        out
    }
}

struct StreamQueue {
    items: VecDeque<StreamEvent>,
    closed: bool,
    senders: usize,
    capacity: usize,
    cancellation: Option<CancellationToken>,
}

/// Sender half of a bounded streaming channel.
pub struct StreamSender {
    inner: Arc<(Mutex<StreamQueue>, Condvar)>,
}

impl fmt::Debug for StreamSender {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StreamSender").finish_non_exhaustive()
    }
}

/// Receiver half of a bounded streaming channel. Dropping or closing it
/// unblocks any waiting sender and cancels the linked turn token if set.
pub struct StreamReceiver {
    inner: Arc<(Mutex<StreamQueue>, Condvar)>,
}

impl fmt::Debug for StreamReceiver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StreamReceiver").finish_non_exhaustive()
    }
}

pub fn stream_channel(capacity: usize) -> (StreamSender, StreamReceiver) {
    build_stream_channel(capacity, None)
}

pub fn stream_channel_with_cancellation(
    capacity: usize,
    cancellation: CancellationToken,
) -> (StreamSender, StreamReceiver) {
    build_stream_channel(capacity, Some(cancellation))
}

fn build_stream_channel(
    capacity: usize,
    cancellation: Option<CancellationToken>,
) -> (StreamSender, StreamReceiver) {
    let inner = Arc::new((
        Mutex::new(StreamQueue {
            items: VecDeque::new(),
            closed: false,
            senders: 1,
            capacity: capacity.max(1),
            cancellation,
        }),
        Condvar::new(),
    ));
    (
        StreamSender {
            inner: Arc::clone(&inner),
        },
        StreamReceiver { inner },
    )
}

impl Clone for StreamSender {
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

impl Drop for StreamSender {
    fn drop(&mut self) {
        let (lock, cv) = &*self.inner;
        let mut queue = lock.lock().unwrap_or_else(|error| error.into_inner());
        queue.senders = queue.senders.saturating_sub(1);
        if queue.senders == 0 {
            queue.closed = true;
            cv.notify_all();
        }
    }
}

impl StreamSender {
    /// Enqueues an event, blocking when full until space opens or the receiver closes.
    /// Returns `false` if the receiver has closed.
    pub fn emit(&self, event: StreamEvent) -> bool {
        let (lock, cv) = &*self.inner;
        let mut queue = lock.lock().unwrap_or_else(|error| error.into_inner());
        while queue.items.len() >= queue.capacity && !queue.closed {
            queue = cv.wait(queue).unwrap_or_else(|error| error.into_inner());
        }
        if queue.closed {
            return false;
        }
        queue.items.push_back(event);
        cv.notify_all();
        true
    }
}

impl StreamReceiver {
    pub fn recv(&self) -> Option<StreamEvent> {
        let (lock, cv) = &*self.inner;
        let mut queue = lock.lock().unwrap_or_else(|error| error.into_inner());
        loop {
            if let Some(event) = queue.items.pop_front() {
                cv.notify_all();
                return Some(event);
            }
            if queue.closed {
                return None;
            }
            queue = cv.wait(queue).unwrap_or_else(|error| error.into_inner());
        }
    }

    pub fn close(&self) {
        let cancellation = {
            let (lock, cv) = &*self.inner;
            let mut queue = lock.lock().unwrap_or_else(|error| error.into_inner());
            let incomplete = queue.senders > 0;
            queue.closed = true;
            queue.items.clear();
            cv.notify_all();
            let token = queue.cancellation.take();
            if incomplete { token } else { None }
        };
        if let Some(token) = cancellation {
            token.cancel();
        }
    }
}

impl Iterator for StreamReceiver {
    type Item = StreamEvent;

    fn next(&mut self) -> Option<Self::Item> {
        self.recv()
    }
}

impl Drop for StreamReceiver {
    fn drop(&mut self) {
        self.close();
    }
}

pub fn emit_stream(sink: &Option<StreamSender>, event: StreamEvent) {
    if let Some(sink) = sink {
        let _ = sink.emit(event);
    }
}

#[cfg(test)]
mod tests {
    use super::{StreamEvent, stream_channel, stream_channel_with_cancellation};
    use crate::CancellationToken;
    use std::time::Duration;

    #[test]
    fn stream_event_json_escapes_control_chars_and_embeds_data() {
        let event = StreamEvent {
            kind: "usage",
            turn_id: Some("turn-\"1\"\x1b".into()),
            text: Some("line1\n\x08\"q\"".into()),
            detail: Some("tool\t\\path".into()),
            data_json: Some("{\"totalTokens\":42}".into()),
            at_ms: 12345,
        };
        let rendered = event.to_json_string();
        assert_eq!(
            rendered,
            "{\"kind\":\"usage\",\"turnId\":\"turn-\\\"1\\\"\\u001b\",\"text\":\"line1\\n\\u0008\\\"q\\\"\",\"detail\":\"tool\\t\\\\path\",\"data\":{\"totalTokens\":42},\"atMs\":12345}"
        );
    }

    #[test]
    fn receiver_close_unblocks_full_sender_and_cancels_linked_token() {
        let token = CancellationToken::default();
        let (tx, rx) = stream_channel_with_cancellation(1, token.clone());
        assert!(tx.emit(StreamEvent::turn_started(Some("t1".into()))));

        let sender_thread = std::thread::spawn(move || {
            // Blocks because capacity is 1, then unblocks once rx closes.
            assert!(!tx.emit(StreamEvent::text_delta(Some("t1".into()), "hello")));
        });
        std::thread::sleep(Duration::from_millis(20));
        rx.close();
        assert!(token.is_cancelled());
        sender_thread.join().unwrap();
    }

    #[test]
    fn dropping_all_senders_ends_iterator() {
        let (tx, rx) = stream_channel(4);
        assert!(tx.emit(StreamEvent::text_delta(None, "a")));
        assert!(tx.emit(StreamEvent::text_delta(None, "b")));
        drop(tx);
        let texts: Vec<_> = rx.map(|e| e.text.unwrap_or_default()).collect();
        assert_eq!(texts, vec!["a", "b"]);
    }
}
