use std::collections::HashMap;
use std::io::{self, BufRead, Write};
use std::sync::{Arc, Condvar, Mutex, OnceLock};

use serde_json::{Value, json};

fn emit(value: Value) {
    static OUTPUT_LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    let _guard = OUTPUT_LOCK.get_or_init(|| Mutex::new(())).lock().unwrap();
    let mut stdout = io::stdout().lock();
    writeln!(stdout, "{value}").unwrap();
    stdout.flush().unwrap();
}

fn main() {
    let mode = std::env::args().nth(1).expect("mock mode");
    let pid = std::process::id();
    let mut count = 0;
    let mut thread_count = 0;
    let mut acp_session_count = 0;
    let mut pending_waits: HashMap<String, Arc<(Mutex<bool>, Condvar)>> = HashMap::new();
    let acp_log = std::env::var("AGENTPOOLS_MOCK_LOG").ok();
    if mode == "acp-engine" {
        run_acp_engine_mock(pid, acp_log);
        return;
    }
    for line in io::stdin().lock().lines() {
        let raw_line = line.unwrap();
        let message: Value = serde_json::from_str(&raw_line).unwrap();
        if mode == "codex" {
            match message["method"].as_str() {
                Some("initialize") => emit(json!({"id":message["id"],"result":{}})),
                Some("thread/start") => {
                    thread_count += 1;
                    let mcp_count = message
                        .pointer("/params/config/mcp_servers")
                        .and_then(Value::as_object)
                        .map(|m| m.len())
                        .unwrap_or(0);
                    let thread_id = if mcp_count > 0 {
                        format!("thread-mcp-{mcp_count}")
                    } else {
                        format!("thread-{thread_count}")
                    };
                    emit(json!({"id":message["id"],"result":{"thread":{"id":thread_id}}}));
                }
                Some("turn/start") => {
                    count += 1;
                    let turn_id = format!("turn-{count}");
                    let text = message
                        .pointer("/params/input/0/text")
                        .and_then(Value::as_str)
                        .unwrap()
                        .to_string();
                    let thread_id = message
                        .pointer("/params/threadId")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string();
                    let answer = if thread_id.starts_with("thread-mcp-") {
                        let suffix = thread_id.strip_prefix("thread-").unwrap();
                        format!("codex:{text}:{count}:{suffix}")
                    } else {
                        format!("codex:{text}:{count}")
                    };
                    emit(json!({"id":message["id"],"result":{"turn":{"id":turn_id}}}));
                    if text.starts_with("wait:") {
                        let gate = Arc::new((Mutex::new(false), Condvar::new()));
                        pending_waits.insert(turn_id.clone(), Arc::clone(&gate));
                        std::thread::spawn(move || {
                            let (lock, cv) = &*gate;
                            let cancelled = lock.lock().unwrap();
                            let (cancelled, _) = cv
                                .wait_timeout_while(
                                    cancelled,
                                    std::time::Duration::from_millis(3000),
                                    |done| !*done,
                                )
                                .unwrap();
                            if *cancelled {
                                return;
                            }
                            emit(
                                json!({"method":"item/completed","params":{"threadId":thread_id,"turnId":turn_id,"item":{"type":"agentMessage","phase":"final_answer","text":answer}}}),
                            );
                            emit(
                                json!({"method":"turn/completed","params":{"threadId":thread_id,"turn":{"id":turn_id,"status":"completed"}}}),
                            );
                        });
                        continue;
                    }
                    let mid = answer.len() / 2;
                    let (part1, part2) = answer.split_at(mid);
                    if !part1.is_empty() {
                        emit(
                            json!({"method":"item/agentMessage/delta","params":{"threadId":thread_id,"turnId":turn_id,"delta":part1}}),
                        );
                    }
                    if !part2.is_empty() {
                        emit(
                            json!({"method":"item/agentMessage/delta","params":{"threadId":thread_id,"turnId":turn_id,"delta":part2}}),
                        );
                    }
                    emit(
                        json!({"method":"item/completed","params":{"threadId":thread_id,"turnId":turn_id,"item":{"type":"agentMessage","phase":"final_answer","text":answer}}}),
                    );
                    emit(
                        json!({"method":"turn/completed","params":{"threadId":thread_id,"turn":{"id":turn_id,"status":"completed"}}}),
                    );
                }
                Some("turn/interrupt") => {
                    if let Some(turn_id) = message.pointer("/params/turnId").and_then(Value::as_str)
                        && let Some(gate) = pending_waits.remove(turn_id)
                    {
                        let (lock, cv) = &*gate;
                        *lock.lock().unwrap() = true;
                        cv.notify_all();
                    }
                    emit(json!({"id":message["id"],"result":{}}));
                }
                Some("thread/delete") => {
                    emit(json!({"id":message["id"],"result":{}}));
                }
                _ => {}
            }
        } else if mode == "acp" {
            if let Some(path) = &acp_log {
                use std::fs::OpenOptions;
                let mut file = OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(path)
                    .unwrap();
                writeln!(file, "{raw_line}").unwrap();
            }
            let id = message["id"].clone();
            match message["method"].as_str() {
                Some("initialize") => emit(json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "protocolVersion": 1,
                        "agentCapabilities": { "sessionCapabilities": { "close": {} } }
                    }
                })),
                Some("session/new") => {
                    acp_session_count += 1;
                    emit(json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "sessionId": format!("acp-session-{acp_session_count}"),
                            "configOptions": [
                                { "id": "model", "currentValue": "default" },
                                { "id": "reasoning_effort", "category": "thought_level", "currentValue": "medium" },
                                { "id": "mode", "currentValue": "ask" }
                            ]
                        }
                    }));
                }
                Some("session/set_config_option") => {
                    let config_id = message["params"]["configId"]
                        .as_str()
                        .unwrap_or("")
                        .to_string();
                    let value = message["params"]["value"]
                        .as_str()
                        .unwrap_or("")
                        .to_string();
                    emit(json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "configOptions": [{ "id": config_id, "currentValue": value }]
                        }
                    }));
                }
                Some("session/prompt") => {
                    let session_id = message["params"]["sessionId"]
                        .as_str()
                        .unwrap_or("acp-session-1")
                        .to_string();
                    let text = message
                        .pointer("/params/prompt/0/text")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string();
                    for update in [
                        json!({"sessionUpdate":"agent_thought_chunk","content":{"type":"text","text":"thinking"}}),
                        json!({"sessionUpdate":"tool_call","title":"search_docs","status":"in_progress"}),
                        json!({"sessionUpdate":"usage_update","usage":{"inputTokens":12,"outputTokens":7,"totalTokens":19}}),
                        json!({"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":format!("mock:{text}")}}),
                    ] {
                        emit(json!({
                            "jsonrpc": "2.0",
                            "method": "session/update",
                            "params": { "sessionId": session_id, "update": update }
                        }));
                    }
                    emit(json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": { "stopReason": "end_turn" }
                    }));
                }
                Some("session/delete" | "session/close") => {
                    emit(json!({ "jsonrpc": "2.0", "id": id, "result": {} }));
                }
                _ => {
                    if !id.is_null() {
                        emit(json!({ "jsonrpc": "2.0", "id": id, "result": {} }));
                    }
                }
            }
        } else if message["type"] == "get_state" {
            emit(
                json!({"id":message["id"],"type":"response","command":"get_state","success":true,"data":{"sessionId":"mock"}}),
            );
        } else if message["type"] == "prompt" {
            count += 1;
            let text = message["message"].as_str().unwrap();
            let answer = format!("pi:{text}:{count}");
            let mid = answer.len() / 2;
            let (part1, part2) = answer.split_at(mid);
            emit(
                json!({"id":message["id"],"type":"response","command":"prompt","success":true,"data":{"disposition":"started"}}),
            );
            if !part1.is_empty() {
                emit(
                    json!({"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":part1}}),
                );
            }
            if !part2.is_empty() {
                emit(
                    json!({"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":part2}}),
                );
            }
            emit(
                json!({"type":"message_end","message":{"role":"assistant","content":[{"type":"text","text":answer}],"stopReason":"end"}}),
            );
            emit(json!({"type":"agent_settled"}));
        } else if message["type"] == "abort" {
            emit(json!({"type":"agent_settled"}));
        }
    }
}

fn run_acp_engine_mock(pid: u32, log_path: Option<String>) {
    use std::fs::OpenOptions;

    emit(json!({
        "jsonrpc": "2.0",
        "method": "ready",
        "params": { "version": "0.4.4", "platform": "mock", "pid": pid }
    }));

    let mut session_count = 0_u64;
    for line in io::stdin().lock().lines() {
        let raw_line = match line {
            Ok(line) => line,
            Err(_) => break,
        };
        let trimmed = raw_line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(mut message) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        if let Some(path) = &log_path {
            message["pid"] = json!(pid);
            if let Ok(mut file) = OpenOptions::new().create(true).append(true).open(path) {
                let line = format!("{message}\n");
                let _ = file.write_all(line.as_bytes());
            }
        }
        let Some(id) = message.get("id").filter(|id| !id.is_null()).cloned() else {
            continue;
        };
        let Some(method) = message.get("method").and_then(Value::as_str) else {
            continue;
        };
        let params = message.get("params").cloned().unwrap_or(Value::Null);
        match method {
            "client/connect" => emit(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "success": true,
                    "status": "connected",
                    "initResponse": {
                        "protocolVersion": 1,
                        "agentCapabilities": {
                            "sessionCapabilities": { "close": {}, "delete": {} }
                        }
                    }
                }
            })),
            "session/open" => {
                session_count += 1;
                emit(json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "sessionId": format!("rt-{pid}-s-{session_count}"),
                        "configOptions": [{ "id": "model", "currentValue": "default" }]
                    }
                }));
            }
            "session/prompt" => {
                let session_id = params
                    .get("sessionId")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let text = params
                    .get("promptText")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                if let Some(rest) = text.strip_prefix("sleep:") {
                    let mut parts = rest.splitn(2, ':');
                    let ms: u64 = parts.next().and_then(|s| s.parse().ok()).unwrap_or(100);
                    let label = parts.next().unwrap_or("").to_string();
                    std::thread::spawn(move || {
                        std::thread::sleep(std::time::Duration::from_millis(ms));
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
                    });
                } else {
                    emit(json!({
                        "jsonrpc": "2.0",
                        "method": "session/update",
                        "params": {
                            "sessionId": session_id,
                            "update": {
                                "sessionUpdate": "agent_message_chunk",
                                "content": { "type": "text", "text": format!("eng:{text}") }
                            }
                        }
                    }));
                    emit(json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": { "result": { "stopReason": "end_turn" } }
                    }));
                }
            }
            "session/delete" | "session/close" | "client/disconnect" => {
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
