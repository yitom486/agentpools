use std::collections::HashMap;
use std::fs::OpenOptions;
use std::io::{self, BufRead, Write};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, mpsc};
use std::thread;
use std::time::Duration;

use serde_json::{Value, json};

fn emit(value: Value) {
    static OUTPUT_LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    let _guard = OUTPUT_LOCK.get_or_init(|| Mutex::new(())).lock().unwrap();
    let mut stdout = io::stdout().lock();
    writeln!(stdout, "{value}").unwrap();
    stdout.flush().unwrap();
}

type CancelGate = Arc<(Mutex<bool>, Condvar)>;

#[derive(Default)]
struct SharedState {
    cancels: Mutex<HashMap<String, CancelGate>>,
    permissions: Mutex<HashMap<String, mpsc::Sender<Value>>>,
    elicitations: Mutex<HashMap<String, mpsc::Sender<Value>>>,
    req_seq: AtomicU64,
}

fn log_line(path: &Option<String>, pid: u32, raw: &str) {
    let Some(path) = path else { return };
    if let Ok(mut entry) = serde_json::from_str::<Value>(raw) {
        entry["pid"] = json!(pid);
        if let Ok(mut file) = OpenOptions::new().create(true).append(true).open(path) {
            let line = format!("{entry}\n");
            let _ = file.write_all(line.as_bytes());
        }
    }
}

fn extract_prompt_display(params: &Value) -> String {
    let prompt_text = params
        .get("promptText")
        .and_then(Value::as_str)
        .unwrap_or("");
    let blocks = params.get("blocks").and_then(Value::as_array);
    let Some(blocks) = blocks else {
        return prompt_text.to_string();
    };
    let text_part: String = blocks
        .iter()
        .filter(|b| b.get("type").and_then(Value::as_str) == Some("text"))
        .filter_map(|b| b.get("text").and_then(Value::as_str))
        .collect::<Vec<_>>()
        .join("");
    let non_text = blocks
        .iter()
        .filter(|b| b.get("type").and_then(Value::as_str) != Some("text"))
        .count();
    let base = if prompt_text.is_empty() {
        text_part
    } else {
        prompt_text.to_string()
    };
    if non_text > 0 {
        format!("{base}+blocks={non_text}")
    } else {
        base
    }
}

fn handle_prompt(
    state: Arc<SharedState>,
    id: Value,
    params: Value,
    session_id: String,
    text: String,
    pre_gate: Option<CancelGate>,
) {
    if let Some(rest) = text.strip_prefix("sleep:") {
        let mut parts = rest.splitn(2, ':');
        let ms: u64 = parts.next().and_then(|s| s.parse().ok()).unwrap_or(100);
        let label = parts.next().unwrap_or("done");
        let gate = pre_gate.unwrap_or_else(|| Arc::new((Mutex::new(false), Condvar::new())));
        emit(json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": session_id,
                "update": {
                    "sessionUpdate": "agent_thought_chunk",
                    "content": { "type": "text", "text": "sleeping" }
                }
            }
        }));
        let (lock, cv) = &*gate;
        let guard = lock.lock().unwrap();
        let (cancelled, _) = cv
            .wait_timeout_while(guard, Duration::from_millis(ms), |done| !*done)
            .unwrap();
        let was_cancelled = *cancelled;
        drop(cancelled);
        state.cancels.lock().unwrap().remove(&session_id);
        if was_cancelled {
            emit(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": { "result": { "stopReason": "cancelled" } }
            }));
            return;
        }
        emit(json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": session_id,
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "content": { "type": "text", "text": format!("eng:{label}") }
                }
            }
        }));
        emit(json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": { "result": { "stopReason": "end_turn" } }
        }));
        return;
    }

    if text.starts_with("wait:") {
        let gate = pre_gate.unwrap_or_else(|| Arc::new((Mutex::new(false), Condvar::new())));
        emit(json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": session_id,
                "update": {
                    "sessionUpdate": "agent_thought_chunk",
                    "content": { "type": "text", "text": "waiting" }
                }
            }
        }));
        let (lock, cv) = &*gate;
        let guard = lock.lock().unwrap();
        let (cancelled, _) = cv
            .wait_timeout_while(guard, Duration::from_millis(5000), |done| !*done)
            .unwrap();
        let was_cancelled = *cancelled;
        drop(cancelled);
        state.cancels.lock().unwrap().remove(&session_id);
        if was_cancelled {
            if text == "wait:ack-only" {
                return;
            }
            let stop = if text == "wait:late-success" {
                "end_turn"
            } else {
                "cancelled"
            };
            emit(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": { "result": { "stopReason": stop } }
            }));
            return;
        }
    }

    if text.starts_with("perm:") || text.starts_with("perm-nonauto:") {
        let non_auto = text.starts_with("perm-nonauto:");
        let req_id = format!("req_{}", state.req_seq.fetch_add(1, Ordering::Relaxed) + 1);
        let (tx, rx) = mpsc::channel();
        state.permissions.lock().unwrap().insert(req_id.clone(), tx);
        let mut req_params = json!({
            "requestId": req_id,
            "sessionId": session_id,
            "toolCall": { "title": "run_shell" },
            "options": [
                { "optionId": "opt-allow", "kind": "allow_once", "name": "Allow once" },
                { "optionId": "opt-deny", "kind": "reject_once", "name": "Deny" }
            ],
            "params": {
                "options": [
                    { "optionId": "opt-allow", "kind": "allow_once", "name": "Allow once" },
                    { "optionId": "opt-deny", "kind": "reject_once", "name": "Deny" }
                ]
            }
        });
        if non_auto {
            req_params["nonAutoApprovable"] = json!(true);
        }
        emit(json!({
            "jsonrpc": "2.0",
            "method": "permission/request",
            "params": req_params
        }));
        let outcome = rx
            .recv_timeout(Duration::from_secs(5))
            .unwrap_or_else(|_| json!({ "outcome": "timeout" }));
        let summary = match outcome.get("outcome").and_then(Value::as_str) {
            Some("selected") => {
                let opt = outcome
                    .get("optionId")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                format!("perm:selected:{opt}")
            }
            Some(other) => format!("perm:{other}"),
            None => "perm:invalid".into(),
        };
        emit(json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": session_id,
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "content": { "type": "text", "text": summary }
                }
            }
        }));
        emit(json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": { "result": { "stopReason": "end_turn" } }
        }));
        return;
    }

    if text.starts_with("elicit:") {
        let req_id = format!(
            "elicit_{}",
            state.req_seq.fetch_add(1, Ordering::Relaxed) + 1
        );
        let (tx, rx) = mpsc::channel();
        state
            .elicitations
            .lock()
            .unwrap()
            .insert(req_id.clone(), tx);
        emit(json!({
            "jsonrpc": "2.0",
            "method": "elicitation/request",
            "params": {
                "requestId": req_id,
                "sessionId": session_id,
                "mode": "form",
                "message": "Provide input"
            }
        }));
        let response = rx
            .recv_timeout(Duration::from_secs(5))
            .unwrap_or_else(|_| json!({ "action": "timeout" }));
        let action = response
            .get("action")
            .and_then(Value::as_str)
            .unwrap_or("unknown");
        emit(json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": session_id,
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "content": { "type": "text", "text": format!("elicit:{action}") }
                }
            }
        }));
        emit(json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": { "result": { "stopReason": "end_turn" } }
        }));
        return;
    }

    let answer = format!("eng:{text}");
    let mid = answer.len() / 2;
    let (p1, p2) = answer.split_at(mid);
    let usage = json!({ "inputTokens": 10, "outputTokens": 5, "totalTokens": 15 });
    let updates = [
        json!({ "sessionUpdate": "agent_thought_chunk", "content": { "type": "text", "text": "thinking" } }),
        json!({ "sessionUpdate": "tool_call", "title": "search_docs", "status": "in_progress" }),
        json!({ "sessionUpdate": "usage_update", "usage": usage }),
        json!({ "sessionUpdate": "agent_message_chunk", "content": { "type": "text", "text": p1 } }),
        json!({ "sessionUpdate": "agent_message_chunk", "content": { "type": "text", "text": p2 } }),
    ];
    for update in updates {
        emit(json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": { "sessionId": session_id, "update": update }
        }));
    }
    // Emit session/event context_usage too; TurnObserver must capture usage without duplicating chunks.
    emit(json!({
        "jsonrpc": "2.0",
        "method": "session/event",
        "params": {
            "type": "context_usage",
            "sessionId": session_id,
            "inputTokens": 10,
            "outputTokens": 5
        }
    }));
    let _ = params;
    emit(json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": {
            "result": {
                "stopReason": "end_turn",
                "usage": usage
            }
        }
    }));
}

fn main() {
    let pid = std::process::id();
    let log_path = std::env::var("AGENTPOOLS_MOCK_LOG").ok();
    let disconnect_flag = std::env::var("AGENTPOOLS_MOCK_DISCONNECT_FLAG").ok();
    let close_only = std::env::var("AGENTPOOLS_MOCK_CLOSE_ONLY").is_ok();
    let state = Arc::new(SharedState::default());
    let mut session_seq: u64 = 0;

    emit(json!({
        "jsonrpc": "2.0",
        "method": "ready",
        "params": { "version": "0.4.4", "platform": "mock", "pid": pid }
    }));

    for line in io::stdin().lock().lines() {
        let raw_line = match line {
            Ok(line) => line,
            Err(_) => break,
        };
        let trimmed = raw_line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(message) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        log_line(&log_path, pid, trimmed);

        // acp-engine main.ts only dispatches messages that carry both `id` and `method`.
        let Some(id) = message.get("id").filter(|id| !id.is_null()).cloned() else {
            continue;
        };
        let Some(method) = message.get("method").and_then(Value::as_str) else {
            continue;
        };
        let params = message.get("params").cloned().unwrap_or(Value::Null);

        match method {
            "ping" => emit(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": { "message": "pong" }
            })),
            "client/connect" => {
                let caps = if close_only {
                    json!({ "close": {} })
                } else {
                    json!({ "close": {}, "delete": {} })
                };
                emit(json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "success": true,
                        "status": "connected",
                        "initResponse": {
                            "protocolVersion": 1,
                            "agentCapabilities": {
                                "sessionCapabilities": caps
                            }
                        }
                    }
                }));
            }
            "client/authenticate" | "client/disconnect" => {
                emit(json!({ "jsonrpc": "2.0", "id": id, "result": { "success": true } }));
            }
            "session/open" => {
                if let Some(flag_path) = &disconnect_flag
                    && !std::path::Path::new(flag_path).exists()
                {
                    let _ = std::fs::write(flag_path, "disconnected-once");
                    emit(json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "error": { "code": -32002, "message": "Client not connected" }
                    }));
                    continue;
                }
                session_seq += 1;
                let session_id = format!("eng-{pid}-s-{session_seq}");
                emit(json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "sessionId": session_id,
                        "restoreMethod": "new",
                        "modes": {
                            "currentModeId": "ask",
                            "availableModes": [{ "id": "ask", "name": "Ask" }, { "id": "code", "name": "Code" }]
                        },
                        "configOptions": [
                            { "id": "model", "name": "Model", "type": "select", "currentValue": "default" },
                            { "id": "reasoning_effort", "name": "Effort", "category": "thought_level", "type": "select", "currentValue": "medium" },
                            { "id": "auto_edit", "name": "Auto Edit", "type": "boolean", "currentValue": false }
                        ],
                        "modelOptions": {
                            "current_model_id": "default",
                            "current_reasoning_effort": "medium"
                        }
                    }
                }));
            }
            "session/set_config" => {
                let config_id = params.get("configId").and_then(Value::as_str).unwrap_or("");
                let requested = params.get("value").cloned().unwrap_or(Value::Null);
                let actual = if requested.as_str() == Some("force-fallback") {
                    json!("fallback-value")
                } else {
                    requested
                };
                emit(json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "result": {
                            "configOptions": [
                                { "id": config_id, "currentValue": actual }
                            ]
                        },
                        "modelOptions": {
                            "current_model_id": if config_id == "model" { actual.clone() } else { json!("default") },
                            "current_reasoning_effort": if config_id == "reasoning_effort" { actual } else { json!("medium") }
                        }
                    }
                }));
            }
            "session/set_mode" => {
                let mode_id = params.get("modeId").and_then(Value::as_str).unwrap_or("");
                let actual = if mode_id == "force-fallback" {
                    "ask"
                } else {
                    mode_id
                };
                emit(json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": { "result": { "modeId": actual } }
                }));
            }
            "session/prompt" => {
                let session_id = params
                    .get("sessionId")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let text = extract_prompt_display(&params);
                let pre_gate = if text.starts_with("sleep:") || text.starts_with("wait:") {
                    let gate = Arc::new((Mutex::new(false), Condvar::new()));
                    state
                        .cancels
                        .lock()
                        .unwrap()
                        .insert(session_id.clone(), Arc::clone(&gate));
                    Some(gate)
                } else {
                    None
                };
                let state = Arc::clone(&state);
                thread::spawn(move || handle_prompt(state, id, params, session_id, text, pre_gate));
            }
            "session/cancel" => {
                if let Some(session_id) = params.get("sessionId").and_then(Value::as_str)
                    && let Some(gate) = state.cancels.lock().unwrap().get(session_id).cloned()
                {
                    let (lock, cv) = &*gate;
                    *lock.lock().unwrap() = true;
                    cv.notify_all();
                }
                emit(json!({ "jsonrpc": "2.0", "id": id, "result": { "success": true } }));
            }
            "permission/respond" => {
                if let Some(req_id) = params.get("requestId").and_then(Value::as_str)
                    && let Some(tx) = state.permissions.lock().unwrap().remove(req_id)
                {
                    let outcome = params.get("outcome").cloned().unwrap_or(Value::Null);
                    let _ = tx.send(outcome);
                }
                emit(json!({ "jsonrpc": "2.0", "id": id, "result": { "success": true } }));
            }
            "elicitation/respond" => {
                if let Some(req_id) = params.get("requestId").and_then(Value::as_str)
                    && let Some(tx) = state.elicitations.lock().unwrap().remove(req_id)
                {
                    let response = params.get("response").cloned().unwrap_or(Value::Null);
                    let _ = tx.send(response);
                }
                emit(json!({ "jsonrpc": "2.0", "id": id, "result": { "success": true } }));
            }
            "session/delete" | "session/close" => {
                emit(json!({ "jsonrpc": "2.0", "id": id, "result": { "success": true } }));
            }
            _ => emit(json!({
                "jsonrpc": "2.0",
                "id": id,
                "error": { "code": -32601, "message": format!("Method {method} not found") }
            })),
        }
    }
}
