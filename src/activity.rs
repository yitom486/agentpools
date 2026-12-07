//! Cooperative turn-activity markers.
//!
//! Long `ask` calls only resolve with the final text, so hosts that enforce
//! first-response / stall timeouts need proof of life while a turn is running.
//! Sessions that observe protocol traffic append markers here; hosts drain
//! them concurrently through the lease. Markers are best-effort telemetry:
//! absence of markers never fails a turn, and runtimes without protocol
//! visibility simply record nothing.

use std::fmt::Write as _;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

/// One turn-lifecycle marker.
#[derive(Debug, Clone)]
pub struct ActivityEvent {
    /// `turn_started` (carries the native turn id) | `activity` | `turn_ended` | `cancelled`.
    pub kind: &'static str,
    /// Native turn id when known.
    pub turn_id: Option<String>,
    /// Optional concise detail describing the activity (e.g. update kind or tool title).
    pub detail: Option<String>,
    /// Unix millis when recorded.
    pub at_ms: u64,
}

impl ActivityEvent {
    pub fn new(kind: &'static str, turn_id: Option<String>) -> Self {
        Self {
            kind,
            turn_id,
            detail: None,
            at_ms: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|duration| duration.as_millis() as u64)
                .unwrap_or(0),
        }
    }

    pub fn with_detail(
        kind: &'static str,
        turn_id: Option<String>,
        detail: impl Into<String>,
    ) -> Self {
        let mut event = Self::new(kind, turn_id);
        let detail = detail.into();
        if !detail.is_empty() {
            event.detail = Some(detail);
        }
        event
    }

    pub fn to_json_string(&self) -> String {
        let kind = json_escape(self.kind);
        let turn = self
            .turn_id
            .as_deref()
            .map(json_escape)
            .map(|escaped| format!("\"{escaped}\""))
            .unwrap_or_else(|| "null".to_owned());
        match self.detail.as_deref() {
            Some(detail) => format!(
                "{{\"kind\":\"{kind}\",\"turnId\":{turn},\"detail\":\"{}\",\"atMs\":{}}}",
                json_escape(detail),
                self.at_ms
            ),
            None => format!(
                "{{\"kind\":\"{kind}\",\"turnId\":{turn},\"atMs\":{}}}",
                self.at_ms
            ),
        }
    }
}

pub(crate) fn json_escape(value: &str) -> String {
    let mut escaped = String::with_capacity(value.len());
    for ch in value.chars() {
        match ch {
            '"' => escaped.push_str("\\\""),
            '\\' => escaped.push_str("\\\\"),
            '\n' => escaped.push_str("\\n"),
            '\r' => escaped.push_str("\\r"),
            '\t' => escaped.push_str("\\t"),
            ch if (ch as u32) < 0x20 => {
                let _ = write!(escaped, "\\u{:04x}", ch as u32);
            }
            _ => escaped.push(ch),
        }
    }
    escaped
}

/// Shared, concurrently drainable activity buffer for one ask.
pub type ActivitySink = Arc<Mutex<Vec<ActivityEvent>>>;

/// Allocate an empty activity buffer shared between a run loop and its host.
pub fn activity_sink() -> ActivitySink {
    Arc::new(Mutex::new(Vec::new()))
}

/// Append a marker; lock poisoning degrades to dropping the marker, never to failing the turn.
pub fn record_activity(sink: &Option<ActivitySink>, kind: &'static str, turn_id: Option<String>) {
    if let Some(sink) = sink
        && let Ok(mut events) = sink.lock()
    {
        events.push(ActivityEvent::new(kind, turn_id));
    }
}

/// Append a marker with optional detail; lock poisoning degrades to dropping the marker.
pub fn record_activity_detail(
    sink: &Option<ActivitySink>,
    kind: &'static str,
    turn_id: Option<String>,
    detail: impl Into<String>,
) {
    if let Some(sink) = sink
        && let Ok(mut events) = sink.lock()
    {
        events.push(ActivityEvent::with_detail(kind, turn_id, detail));
    }
}

/// Take all buffered markers, leaving the buffer empty.
pub fn drain_activity(sink: &ActivitySink) -> Vec<ActivityEvent> {
    sink.lock()
        .map(|mut events| std::mem::take(&mut *events))
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::{ActivityEvent, json_escape};

    #[test]
    fn json_escape_handles_all_control_characters_and_delimiters() {
        let raw = "a\"b\\c\nd\re\tf\x00g\x08h\x0ci\x1b[31mred\x1b[0m";
        let escaped = json_escape(raw);
        assert_eq!(
            escaped,
            "a\\\"b\\\\c\\nd\\re\\tf\\u0000g\\u0008h\\u000ci\\u001b[31mred\\u001b[0m"
        );
    }

    #[test]
    fn to_json_string_renders_with_and_without_optional_fields() {
        let bare = ActivityEvent::new("turn_started", None);
        let bare_json = bare.to_json_string();
        assert!(bare_json.starts_with("{\"kind\":\"turn_started\",\"turnId\":null,\"atMs\":"));
        assert!(!bare_json.contains("\"detail\""));

        let detailed = ActivityEvent::with_detail(
            "activity",
            Some("turn-\"1\"\\x\x1b".into()),
            "tool \x1b[31m\"run\"\nline\x08",
        );
        let detailed_json = detailed.to_json_string();
        assert!(detailed_json.contains("\"turnId\":\"turn-\\\"1\\\"\\\\x\\u001b\""));
        assert!(detailed_json.contains("\"detail\":\"tool \\u001b[31m\\\"run\\\"\\nline\\u0008\""));
    }
}
