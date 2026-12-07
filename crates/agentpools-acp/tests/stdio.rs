#![cfg(feature = "test-support")]

use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use agentpools::{AcquireError, AgentPool, CancellationToken, PoolConfig, ShutdownMode, TaskError};
use agentpools_acp::{
    ACP_POOL_API_VERSION, AcpAgentOptions, AcpBackend, AcpConfig, AcpError, AcpPoolOptions,
    AcpPrompt, AcpTimeoutOptions, HostRequestHandler, SharedAcpBackend,
};
use serde_json::{Value, json};

static NEXT_LOG: AtomicU64 = AtomicU64::new(1);

fn test_config(scenario: &str) -> (AcpConfig, PathBuf) {
    let path = std::env::temp_dir().join(format!(
        "agentpools-acp-{}-{}-{}.jsonl",
        std::process::id(),
        scenario,
        NEXT_LOG.fetch_add(1, Ordering::Relaxed)
    ));
    let mut config = AcpConfig::new(
        env!("CARGO_BIN_EXE_agentpools-acp-mock-agent"),
        std::env::current_dir().unwrap(),
    );
    config
        .env
        .insert("AGENTPOOLS_MOCK_LOG".into(), path.as_os_str().into());
    config
        .env
        .insert("AGENTPOOLS_MOCK_SCENARIO".into(), scenario.into());
    config.handshake_timeout = Duration::from_secs(2);
    config.prompt_timeout = Duration::from_secs(2);
    config.close_timeout = Duration::from_secs(2);
    (config, path)
}

fn pool(config: AcpConfig) -> AgentPool<AcpBackend> {
    AgentPool::new(
        AcpBackend,
        config,
        PoolConfig {
            workers: 1,
            max_queued: 4,
        },
    )
    .unwrap()
}

fn ask_once(
    pool: &AgentPool<AcpBackend>,
    prompt: AcpPrompt,
) -> Result<agentpools_acp::AcpResponse, TaskError<AcpError>> {
    let mut lease = pool.acquire().expect("reserve worker");
    let result = lease.ask(prompt);
    lease.finish().expect("release worker");
    result
}

fn log(path: &PathBuf) -> Vec<Value> {
    let content = fs::read_to_string(path).unwrap();
    // Polling tests may read while the mock process is still appending a line.
    // Parse only complete newline-terminated JSON-RPC log entries.
    let complete = if content.ends_with('\n') {
        content.as_str()
    } else {
        content.rsplit_once('\n').map_or("", |(head, _)| head)
    };
    complete
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn count_method(messages: &[Value], method: &str) -> usize {
    messages
        .iter()
        .filter(|message| message.get("method").and_then(Value::as_str) == Some(method))
        .count()
}

#[test]
fn real_stdio_roundtrip_reuses_session_and_forwards_mcp_config() {
    let (mut config, path) = test_config("");
    let mcp = vec![
        json!({"name":"caller-files", "command":"files-mcp", "args":["--readonly"], "env":[]}),
        json!({"name":"caller-search", "url":"http://localhost:3000/mcp", "type":"http"}),
    ];
    config.mcp_servers = mcp.clone();
    let mut pool = pool(config);
    let first = ask_once(&pool, AcpPrompt::text("one")).unwrap();
    let second = ask_once(&pool, AcpPrompt::text("two")).unwrap();
    assert_eq!(first.text, "mock:one");
    assert_eq!(second.text, "mock:two");
    assert_eq!(first.stop_reason, "end_turn");
    let report = pool.shutdown(ShutdownMode::Drain);
    assert_eq!(report.panicked_workers, 0);
    assert!(report.close_errors.is_empty());
    let messages = log(&path);
    assert_eq!(count_method(&messages, "initialize"), 1);
    assert_eq!(count_method(&messages, "session/new"), 1);
    assert_eq!(count_method(&messages, "session/prompt"), 2);
    assert_eq!(count_method(&messages, "session/close"), 1);
    let new = messages
        .iter()
        .find(|message| message["method"] == "session/new")
        .unwrap();
    assert_eq!(new["params"]["mcpServers"], json!(mcp));
    let _ = fs::remove_file(path);
}

#[test]
fn shared_process_routes_concurrent_sessions_and_uses_global_request_ids() {
    let (mut first, path) = test_config("shared-concurrency");
    first.mcp_servers = vec![json!({"name":"first-tool"})];
    let mut second = AcpConfig::new(
        env!("CARGO_BIN_EXE_agentpools-acp-mock-agent"),
        std::env::current_dir().unwrap(),
    );
    second.env = first.env.clone();
    second.handshake_timeout = first.handshake_timeout;
    second.prompt_timeout = first.prompt_timeout;
    second.close_timeout = first.close_timeout;
    second.mcp_servers = vec![json!({"name":"second-tool"})];

    let backend = SharedAcpBackend::new();
    let mut pool =
        AgentPool::with_agents(vec![(backend.clone(), first), (backend, second)], 4).unwrap();
    let mut slow_lease = pool.acquire_to(0).unwrap();
    let mut fast_lease = pool.acquire_to(1).unwrap();
    let slow_call = std::thread::spawn(move || {
        let result = slow_lease.ask(AcpPrompt::text("slow")).unwrap();
        slow_lease.finish().unwrap();
        result
    });
    let fast = fast_lease.ask(AcpPrompt::text("fast")).unwrap();
    fast_lease.finish().unwrap();
    let slow = slow_call.join().unwrap();
    assert!(
        fast.text.ends_with(":fast"),
        "unexpected response: {fast:?}"
    );
    assert!(
        slow.text.ends_with(":slow"),
        "unexpected response: {slow:?}"
    );

    let report = pool.shutdown(ShutdownMode::Drain);
    assert_eq!(report.panicked_workers, 0);
    assert!(report.close_errors.is_empty());

    let messages = log(&path);
    assert_eq!(count_method(&messages, "initialize"), 1);
    assert_eq!(count_method(&messages, "session/new"), 2);
    assert_eq!(count_method(&messages, "session/prompt"), 2);
    assert_eq!(count_method(&messages, "session/close"), 2);

    let session_ids = messages
        .iter()
        .filter_map(|message| message.get("mockSessionCreated").and_then(Value::as_str))
        .collect::<HashSet<_>>();
    assert_eq!(session_ids.len(), 2);
    let tool_names = messages
        .iter()
        .filter(|message| message["method"] == "session/new")
        .filter_map(|message| message["params"]["mcpServers"][0]["name"].as_str())
        .collect::<HashSet<_>>();
    assert_eq!(tool_names, HashSet::from(["first-tool", "second-tool"]));

    let request_ids = messages
        .iter()
        .filter(|message| message.get("method").is_some())
        .filter_map(|message| message.get("id").and_then(Value::as_u64))
        .collect::<Vec<_>>();
    assert_eq!(
        request_ids.iter().copied().collect::<HashSet<_>>().len(),
        request_ids.len()
    );
    let _ = fs::remove_file(path);
}

#[test]
fn language_config_builds_pool_and_forwards_mcp_servers_to_acp() {
    let path = std::env::temp_dir().join(format!(
        "agentpools-acp-language-api-{}-{}.jsonl",
        std::process::id(),
        NEXT_LOG.fetch_add(1, Ordering::Relaxed)
    ));
    let mcp = vec![json!({
        "name": "caller-calculator",
        "command": "calculator-mcp",
        "args": ["--readonly"],
        "env": [{"name": "MODE", "value": "test"}]
    })];
    let options = AcpPoolOptions {
        api_version: ACP_POOL_API_VERSION,
        agents: vec![AcpAgentOptions {
            program: env!("CARGO_BIN_EXE_agentpools-acp-mock-agent").into(),
            args: Vec::new(),
            env: BTreeMap::from([(
                "AGENTPOOLS_MOCK_LOG".into(),
                path.to_string_lossy().into_owned(),
            )]),
            cwd: std::env::current_dir().unwrap(),
            mcp_servers: mcp.clone(),
            auth_method: None,
            model: None,
            effort: None,
            config_options: BTreeMap::new(),
            timeouts: AcpTimeoutOptions {
                handshake_ms: 2_000,
                prompt_ms: 2_000,
                close_ms: 2_000,
            },
            inherit_stderr: false,
            auto_approve_permissions: false,
            ephemeral: true,
        }],
        max_queued: 4,
    };
    let mut pool = options.build().unwrap();
    let response = ask_once(&pool, AcpPrompt::text("hello from the language API")).unwrap();
    assert_eq!(response.text, "mock:hello from the language API");
    pool.shutdown(ShutdownMode::Drain);

    let messages = log(&path);
    let session_new = messages
        .iter()
        .find(|message| message["method"] == "session/new")
        .unwrap();
    assert_eq!(session_new["params"]["mcpServers"], json!(mcp));
    let _ = fs::remove_file(path);
}

struct PermissionHandler;

impl HostRequestHandler for PermissionHandler {
    fn handle(&self, method: &str, _: &Value) -> Result<Value, AcpError> {
        assert_eq!(method, "session/request_permission");
        Ok(json!({"outcome":{"outcome":"selected","optionId":"allow-once"}}))
    }
}

#[test]
fn agent_permission_request_reaches_caller_handler() {
    let (mut config, path) = test_config("permission");
    config.host_handler = Some(Arc::new(PermissionHandler));
    let mut pool = pool(config);
    let response = ask_once(&pool, AcpPrompt::text("use tool")).unwrap();
    assert_eq!(response.text, "mock:use tool");
    pool.shutdown(ShutdownMode::Drain);
    let messages = log(&path);
    let reply = messages
        .iter()
        .find(|message| message["id"] == 900)
        .unwrap();
    assert_eq!(reply["result"]["outcome"]["optionId"], "allow-once");
    let _ = fs::remove_file(path);
}

#[test]
fn permission_is_cancelled_when_caller_did_not_supply_handler() {
    let (config, path) = test_config("permission");
    let mut pool = pool(config);
    let response = ask_once(&pool, AcpPrompt::text("use tool")).unwrap();
    assert_eq!(response.text, "mock:use tool");
    pool.shutdown(ShutdownMode::Drain);
    let messages = log(&path);
    let reply = messages
        .iter()
        .find(|message| message["id"] == 900)
        .unwrap();
    assert_eq!(reply["result"]["outcome"]["outcome"], "cancelled");
    let _ = fs::remove_file(path);
}

#[test]
fn explicit_authentication_happens_before_session_creation() {
    let (mut config, path) = test_config("auth-required");
    config.auth_method = Some("api-key".into());
    let mut pool = pool(config);
    assert_eq!(
        ask_once(&pool, AcpPrompt::text("hello")).unwrap().text,
        "mock:hello"
    );
    pool.shutdown(ShutdownMode::Drain);
    let messages = log(&path);
    let methods = messages
        .iter()
        .filter_map(|message| message.get("method").and_then(Value::as_str))
        .collect::<Vec<_>>();
    assert_eq!(
        &methods[..3],
        &["initialize", "authenticate", "session/new"]
    );
    let _ = fs::remove_file(path);
}

#[test]
fn requested_model_is_set_and_verified_before_prompt() {
    let (mut config, path) = test_config("");
    config.model = Some("gpt-6-luna".into());
    let mut pool = pool(config);
    assert_eq!(
        ask_once(&pool, AcpPrompt::text("hello")).unwrap().text,
        "mock:hello"
    );
    pool.shutdown(ShutdownMode::Drain);
    let messages = log(&path);
    let methods = messages
        .iter()
        .filter_map(|message| message.get("method").and_then(Value::as_str))
        .collect::<Vec<_>>();
    assert_eq!(
        &methods[..4],
        &[
            "initialize",
            "session/new",
            "session/set_config_option",
            "session/prompt"
        ]
    );
    let selected = messages
        .iter()
        .find(|message| message["method"] == "session/set_config_option")
        .unwrap();
    assert_eq!(selected["params"]["configId"], "model");
    assert_eq!(selected["params"]["value"], "gpt-6-luna");
    let _ = fs::remove_file(path);
}

#[test]
fn model_mismatch_rejects_session_before_prompt() {
    let (mut config, path) = test_config("model-ignored");
    config.model = Some("gpt-6-luna".into());
    let mut pool = pool(config);
    assert!(matches!(
        pool.acquire(),
        Err(AcquireError::Open(AcpError::Protocol(_)))
    ));
    pool.shutdown(ShutdownMode::Drain);
    let messages = log(&path);
    assert_eq!(count_method(&messages, "session/set_config_option"), 1);
    assert_eq!(count_method(&messages, "session/prompt"), 0);
    let _ = fs::remove_file(path);
}

#[test]
fn close_method_is_not_sent_when_agent_did_not_advertise_it() {
    let (config, path) = test_config("no-close");
    let mut pool = pool(config);
    ask_once(&pool, AcpPrompt::text("hello")).unwrap();
    pool.shutdown(ShutdownMode::Drain);
    assert_eq!(count_method(&log(&path), "session/close"), 0);
    let _ = fs::remove_file(path);
}

#[test]
fn cancellation_sends_acp_cancel_and_closes_session() {
    let (config, path) = test_config("cancel");
    let mut pool = pool(config);
    let mut lease = pool.acquire().unwrap();
    let token = CancellationToken::default();
    let cancellation = token.clone();
    let call = std::thread::spawn(move || {
        let result = lease.ask_with_cancellation(AcpPrompt::text("wait"), cancellation);
        lease.finish().unwrap();
        result
    });
    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline {
        if path.exists() && count_method(&log(&path), "session/prompt") == 1 {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(count_method(&log(&path), "session/prompt"), 1);
    token.cancel();
    assert!(matches!(
        call.join().unwrap(),
        Err(TaskError::Run {
            source: AcpError::Cancelled,
            ..
        })
    ));
    pool.shutdown(ShutdownMode::Drain);
    let messages = log(&path);
    assert_eq!(count_method(&messages, "session/cancel"), 1);
    assert_eq!(count_method(&messages, "session/close"), 1);
    let _ = fs::remove_file(path);
}

#[test]
fn auto_approve_permissions_answers_without_explicit_handler() {
    let (mut config, path) = test_config("permission");
    config.auto_approve_permissions = true;
    let mut pool = pool(config);
    let response = ask_once(&pool, AcpPrompt::text("use tool")).unwrap();
    assert_eq!(response.text, "mock:use tool");
    pool.shutdown(ShutdownMode::Drain);
    let messages = log(&path);
    let reply = messages
        .iter()
        .find(|message| message["id"] == 900)
        .unwrap();
    assert_eq!(reply["result"]["outcome"]["optionId"], "allow-once");
    let _ = fs::remove_file(path);
}

#[test]
fn incompatible_protocol_version_fails_before_session_creation() {
    let (config, path) = test_config("bad-version");
    let mut pool = pool(config);
    assert!(matches!(
        pool.acquire(),
        Err(AcquireError::Open(AcpError::Protocol(_)))
    ));
    pool.shutdown(ShutdownMode::Drain);
    let messages = log(&path);
    assert_eq!(count_method(&messages, "initialize"), 1);
    assert_eq!(count_method(&messages, "session/new"), 0);
    let _ = fs::remove_file(path);
}

#[test]
fn recoverable_agent_error_keeps_session_for_next_lease() {
    let (config, path) = test_config("prompt-error");
    let mut pool = pool(config);
    for _ in 0..2 {
        assert!(matches!(
            ask_once(&pool, AcpPrompt::text("fail")),
            Err(TaskError::Run {
                source: AcpError::Remote { .. },
                ..
            })
        ));
    }
    pool.shutdown(ShutdownMode::Drain);
    let messages = log(&path);
    assert_eq!(count_method(&messages, "initialize"), 1);
    assert_eq!(count_method(&messages, "session/new"), 1);
    assert_eq!(count_method(&messages, "session/close"), 1);
    let _ = fs::remove_file(path);
}

#[test]
fn retry_keeps_the_same_acp_session_and_blocks_queued_work_until_release() {
    let (config, path) = test_config("recover-on-feedback");
    let mut pool = pool(config);
    let mut lease = pool.acquire_to(0).unwrap();
    let error = lease.ask(AcpPrompt::text("initial")).unwrap_err();
    assert!(matches!(
        error,
        TaskError::Run {
            source: AcpError::Remote { .. },
            close: None
        }
    ));

    // The first call has failed, but the caller still owns this worker while
    // deciding how to respond. A queued lease must not become ready yet.
    let queued = pool.request_lease_to(0).unwrap();
    let (ready, acquired) = mpsc::channel();
    let queued_call = std::thread::spawn(move || {
        let mut next = queued.wait().unwrap();
        ready.send(()).unwrap();
        let response = next.ask(AcpPrompt::text("queued")).unwrap();
        next.finish().unwrap();
        response
    });
    assert_eq!(pool.status().active, 1);
    assert_eq!(pool.status().queued, 1);
    let acquired_during_feedback = acquired.recv_timeout(Duration::from_millis(150)).is_ok();

    let response = lease
        .ask(AcpPrompt::text(format!(
            "The previous attempt failed: {error}. Please retry."
        )))
        .unwrap();
    assert!(response.text.contains("mock failure"));
    assert_eq!(pool.status().active, 1);
    assert_eq!(pool.status().queued, 1);
    let acquired_during_retry = acquired.recv_timeout(Duration::from_millis(150)).is_ok();
    let before_release = log(&path);
    assert_eq!(count_method(&before_release, "session/prompt"), 2);

    lease.finish().unwrap();
    assert!(acquired.recv_timeout(Duration::from_secs(2)).is_ok());
    let queued_response = queued_call.join().unwrap();
    assert_eq!(queued_response.text, "mock:queued");
    let report = pool.shutdown(ShutdownMode::Drain);
    assert_eq!(report.panicked_workers, 0);
    assert!(report.close_errors.is_empty());
    assert!(
        !acquired_during_feedback,
        "queued lease acquired during feedback"
    );
    assert!(!acquired_during_retry, "queued lease acquired during retry");

    let messages = log(&path);
    assert_eq!(count_method(&messages, "initialize"), 1);
    assert_eq!(count_method(&messages, "session/new"), 1);
    assert_eq!(count_method(&messages, "session/prompt"), 3);
    assert_eq!(count_method(&messages, "session/close"), 1);
    let prompts = messages
        .iter()
        .filter(|message| message["method"] == "session/prompt")
        .collect::<Vec<_>>();
    assert_eq!(prompts[0]["params"]["prompt"][0]["text"], "initial");
    assert!(
        prompts[1]["params"]["prompt"][0]["text"]
            .as_str()
            .unwrap()
            .contains("mock failure")
    );
    assert_eq!(prompts[2]["params"]["prompt"][0]["text"], "queued");
    let session_ids = prompts
        .iter()
        .map(|message| message["params"]["sessionId"].as_str().unwrap())
        .collect::<HashSet<_>>();
    assert_eq!(session_ids, HashSet::from(["mock-session"]));
    let _ = fs::remove_file(path);
}

#[cfg(feature = "mcp-example")]
#[test]
fn injected_official_mcp_add_tool_is_called_through_mock_acp_agent() {
    let (mut config, path) = test_config("mcp-add");
    config.mcp_servers = vec![json!({
        "name": "calculator",
        "command": env!("CARGO_BIN_EXE_agentpools-mcp-add"),
        "args": [],
        "env": []
    })];
    let mut pool = pool(config);
    let response = ask_once(&pool, AcpPrompt::text("add 2 and 3")).unwrap();
    assert_eq!(response.text, "mock:5");
    let response = ask_once(&pool, AcpPrompt::text("add 8 and 13")).unwrap();
    assert_eq!(response.text, "mock:21");
    pool.shutdown(ShutdownMode::Drain);
    let messages = log(&path);
    assert_eq!(count_method(&messages, "session/new"), 1);
    assert_eq!(count_method(&messages, "session/prompt"), 2);
    let _ = fs::remove_file(path);
}

#[test]
fn effort_cascade_and_config_options_are_negotiated_and_verified() {
    let (mut config, path) = test_config("effort-cascade");
    config.model = Some("gpt-5.4".into());
    config.effort = Some("high".into());
    let mut pool = pool(config);
    let response = ask_once(&pool, AcpPrompt::text("hello effort")).unwrap();
    assert_eq!(response.text, "mock:hello effort");
    pool.shutdown(ShutdownMode::Drain);

    let messages = log(&path);
    let sets = messages
        .iter()
        .filter(|message| message["method"] == "session/set_config_option")
        .map(|message| {
            (
                message["params"]["configId"].as_str().unwrap().to_owned(),
                message["params"]["value"].as_str().unwrap().to_owned(),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        sets,
        vec![
            ("model".to_string(), "gpt-5.4".to_string()),
            ("thought_level".to_string(), "high".to_string())
        ]
    );
    let _ = fs::remove_file(path);
}

#[test]
fn ignored_effort_is_rejected_before_returning_session() {
    let (mut config, path) = test_config("effort-ignored");
    config.effort = Some("max".into());
    let mut pool = pool(config);
    let error = match pool.acquire() {
        Ok(_) => panic!("expected effort mismatch to reject session"),
        Err(error) => error,
    };
    assert!(matches!(error, AcquireError::Open(_)), "got {error:?}");
    assert!(error.to_string().contains("requested effort max"));
    pool.shutdown(ShutdownMode::Drain);
    let _ = fs::remove_file(path);
}

#[test]
fn acp_and_shared_acp_capture_activity_details_usage_and_multimodal() {
    use agentpools::{activity_sink, drain_activity};

    let (mut config, path) = test_config("rich-activity");
    config
        .env
        .insert("AGENTPOOLS_MOCK_MULTI_SESSION".into(), "1".into());
    config.config_options.clear();
    let backend = agentpools_acp::SharedAcpBackend::new();
    let mut pool = AgentPool::with_agents(vec![(backend, config)], 4).unwrap();
    let mut lease = pool.acquire().unwrap();
    let sink = activity_sink();
    let prompt = AcpPrompt::from_content(vec![
        json!({"type":"text","text":"inspect"}),
        json!({"type":"image","data":"AAAA","mimeType":"image/png"}),
    ])
    .with_activity(sink.clone());
    let response = lease.ask(prompt).unwrap();
    assert_eq!(response.text, "mock:inspect+images=1");
    assert_eq!(
        response.usage,
        Some(json!({"inputTokens": 12, "outputTokens": 7, "totalTokens": 19}))
    );

    let events = drain_activity(&sink);
    let details = events
        .iter()
        .filter_map(|event| event.detail.as_deref())
        .collect::<Vec<_>>();
    assert_eq!(events.first().map(|event| event.kind), Some("turn_started"));
    assert_eq!(events.last().map(|event| event.kind), Some("turn_ended"));
    assert!(details.contains(&"thought"), "details: {details:?}");
    assert!(
        details.contains(&"tool_call: search_docs"),
        "details: {details:?}"
    );
    assert!(details.contains(&"usage_update"), "details: {details:?}");
    assert!(details.contains(&"message_chunk"), "details: {details:?}");

    lease.finish().unwrap();
    pool.shutdown(ShutdownMode::Drain);
    let _ = fs::remove_file(path);
}

#[test]
fn shared_acp_crash_captures_stderr_and_auto_respawns() {
    let (mut config, path) = test_config("crash-once-with-stderr");
    let marker = path.with_extension("crash.marker");
    let _ = fs::remove_file(&marker);
    config
        .env
        .insert("AGENTPOOLS_MOCK_MULTI_SESSION".into(), "1".into());
    config
        .env
        .insert("AGENTPOOLS_MOCK_CRASH_MARKER".into(), marker.clone().into());

    let backend = agentpools_acp::SharedAcpBackend::new();
    let mut pool = AgentPool::with_agents(vec![(backend, config)], 4).unwrap();
    let mut lease = pool.acquire().unwrap();

    // First turn crashes the shared process intentionally while writing stderr.
    let err = lease.ask(AcpPrompt::text("trigger crash")).unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("FATAL_ACP_STDERR: simulated crash diagnostics"),
        "expected stderr tail in crash error, got: {msg}"
    );

    // Dead shared process is evicted and automatically respawned on next ask.
    let recovered = lease.ask(AcpPrompt::text("after respawn")).unwrap();
    assert_eq!(recovered.text, "mock:after respawn");

    lease.finish().unwrap();
    pool.shutdown(ShutdownMode::Drain);
    let _ = fs::remove_file(path);
    let _ = fs::remove_file(marker);
}

#[test]
fn standalone_acp_cancel_with_remote_error_returns_cancelled_and_closes_session() {
    use agentpools::{activity_sink, drain_activity};

    let (config, path) = test_config("cancel-error");
    let mut pool = pool(config);
    let mut lease = pool.acquire().unwrap();
    let sink = activity_sink();
    let token = CancellationToken::default();
    let cancellation = token.clone();
    let prompt = AcpPrompt::text("wait").with_activity(sink.clone());

    let (result_tx, result_rx) = mpsc::channel();
    let worker = std::thread::spawn(move || {
        let result = lease.ask_with_cancellation(prompt, cancellation);
        let _ = result_tx.send(result);
        lease
    });

    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline {
        if path.exists() && count_method(&log(&path), "session/prompt") == 1 {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(count_method(&log(&path), "session/prompt"), 1);
    token.cancel();

    let err = result_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    assert!(
        matches!(
            err,
            Err(TaskError::Run {
                source: AcpError::Cancelled,
                ..
            })
        ),
        "expected Cancelled even when agent replies with JSON-RPC error, got: {err:?}"
    );

    let events = drain_activity(&sink);
    assert!(
        events.iter().any(|event| event.kind == "cancelled"),
        "expected cancelled activity marker, got: {events:?}"
    );

    // Session was closed on cancel, so next ask opens a fresh session cleanly.
    let mut lease = worker.join().unwrap();
    let recovered = lease.ask(AcpPrompt::text("after cancel")).unwrap();
    assert_eq!(recovered.text, "mock:after cancel");
    lease.finish().unwrap();

    pool.shutdown(ShutdownMode::Drain);
    let messages = log(&path);
    assert_eq!(count_method(&messages, "session/cancel"), 1);
    assert_eq!(count_method(&messages, "session/new"), 2);
    let _ = fs::remove_file(path);
}

#[test]
fn activity_event_json_with_control_chars_parses_cleanly() {
    use agentpools::ActivityEvent;

    let event = ActivityEvent::with_detail(
        "activity",
        Some("t1".into()),
        "tool \x1b[31mred\x1b[0m\x08\n\"q\"",
    );
    let parsed: Value = serde_json::from_str(&event.to_json_string())
        .expect("ActivityEvent::to_json_string must produce valid JSON");
    assert_eq!(parsed["kind"], "activity");
    assert_eq!(parsed["turnId"], "t1");
    assert_eq!(parsed["detail"], "tool \x1b[31mred\x1b[0m\x08\n\"q\"");
}

#[test]
fn force_shutdown_and_lease_cancel_abort_hung_acp_initialize_promptly() {
    let (mut config, path) = test_config("hang-init");
    config.handshake_timeout = Duration::from_secs(10);
    let mut pool = pool(config);
    let handle = pool.request_lease().unwrap();

    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline {
        if path.exists() && count_method(&log(&path), "initialize") == 1 {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }

    let started = Instant::now();
    let report = pool.shutdown(ShutdownMode::Force);
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "Force shutdown waited on hung initialize: {:?}",
        started.elapsed()
    );
    assert_eq!(report.panicked_workers, 0);
    assert!(matches!(handle.wait(), Err(AcquireError::Cancelled)));
    let _ = fs::remove_file(path);
}

#[test]
fn standalone_and_shared_acp_emit_stream_events() {
    use agentpools::{AgentBackend, stream_channel};

    fn verify<B>(backend: B)
    where
        B: AgentBackend<
                Config = AcpConfig,
                Request = AcpPrompt,
                Response = agentpools_acp::AcpResponse,
                Error = AcpError,
            >,
    {
        let (mut config, path) = test_config("rich-activity");
        config
            .env
            .insert("AGENTPOOLS_MOCK_MULTI_SESSION".into(), "1".into());
        let mut pool = AgentPool::with_agents(vec![(backend, config)], 4).unwrap();
        let mut lease = pool.acquire().unwrap();
        let (tx, rx) = stream_channel(64);
        let prompt = AcpPrompt::text("stream-acp").with_stream(tx);
        let pending = lease
            .start_ask_with_cancellation(prompt, CancellationToken::default())
            .unwrap();
        let events: Vec<_> = rx.collect();
        let response = pending.wait().unwrap();
        assert_eq!(response.text, "mock:stream-acp");

        let kinds: Vec<_> = events.iter().map(|e| e.kind).collect();
        assert_eq!(kinds.first().copied(), Some("turn_started"));
        assert_eq!(kinds.last().copied(), Some("turn_ended"));
        assert!(kinds.contains(&"thought_delta"), "kinds: {kinds:?}");
        assert!(kinds.contains(&"tool_call"), "kinds: {kinds:?}");
        assert!(kinds.contains(&"usage"), "kinds: {kinds:?}");
        assert!(kinds.contains(&"text_delta"), "kinds: {kinds:?}");
        let streamed_text: String = events
            .iter()
            .filter(|e| e.kind == "text_delta")
            .filter_map(|e| e.text.as_deref())
            .collect();
        assert_eq!(streamed_text, "mock:stream-acp");

        lease.finish().unwrap();
        pool.shutdown(ShutdownMode::Drain);
        let _ = fs::remove_file(path);
    }

    verify(AcpBackend);
    verify(SharedAcpBackend::new());
}
