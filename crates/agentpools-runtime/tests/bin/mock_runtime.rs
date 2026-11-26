use std::io::{self, BufRead, Write};

use serde_json::{Value, json};

fn emit(value: Value) {
    let mut stdout = io::stdout().lock();
    writeln!(stdout, "{value}").unwrap();
    stdout.flush().unwrap();
}

fn main() {
    let mode = std::env::args().nth(1).expect("mock mode");
    let mut count = 0;
    let mut thread_count = 0;
    let mut acp_session_count = 0;
    let acp_log = std::env::var("AGENTPOOLS_MOCK_LOG").ok();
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
                        .unwrap();
                    // Cancel test hook: "wait:*" turns complete only after a
                    // delay, giving the client time to cancel mid-turn.
                    // The client must return Cancelled promptly via
                    // turn/interrupt instead of waiting out the delay.
                    if let Some(rest) = text.strip_prefix("wait:") {
                        std::thread::sleep(std::time::Duration::from_millis(3000));
                        let _ = rest;
                    }
                    let thread_id = message
                        .pointer("/params/threadId")
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    let answer = if thread_id.starts_with("thread-mcp-") {
                        let suffix = thread_id.strip_prefix("thread-").unwrap();
                        format!("codex:{text}:{count}:{suffix}")
                    } else {
                        format!("codex:{text}:{count}")
                    };
                    emit(
                        json!({"method":"item/completed","params":{"threadId":thread_id,"turnId":turn_id,"item":{"type":"agentMessage","phase":"final_answer","text":answer}}}),
                    );
                    emit(json!({"id":message["id"],"result":{"turn":{"id":turn_id}}}));
                    emit(
                        json!({"method":"turn/completed","params":{"threadId":thread_id,"turn":{"id":turn_id,"status":"completed"}}}),
                    );
                }
                Some("turn/interrupt") => {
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
            emit(
                json!({"id":message["id"],"type":"response","command":"prompt","success":true,"data":{"disposition":"started"}}),
            );
            emit(
                json!({"type":"message_end","message":{"role":"assistant","content":[{"type":"text","text":format!("pi:{text}:{count}")}],"stopReason":"end"}}),
            );
            emit(json!({"type":"agent_settled"}));
        } else if message["type"] == "abort" {
            emit(json!({"type":"agent_settled"}));
        }
    }
}
