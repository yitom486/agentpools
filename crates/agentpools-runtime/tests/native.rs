use agentpools::ShutdownMode;
use agentpools::{CancellationToken, TaskError, activity_sink, drain_activity};

use agentpools_runtime::{RuntimePrompt, build_pool};
use serde_json::json;

#[test]
fn mixed_native_workers_keep_their_own_sessions() {
    let program = env!("CARGO_BIN_EXE_mock_runtime");
    let cwd = std::env::current_dir().unwrap();
    let options = json!({
        "apiVersion": 2,
        "maxQueued": 4,
        "agents": [
            {"runtime":"codexAppServer","program":program,"args":["codex"],"cwd":cwd},
            {"runtime":"piRpc","program":program,"args":["pi"],"cwd":cwd}
        ]
    });
    let mut pool = build_pool(&options.to_string()).unwrap();
    let mut codex = pool.acquire_to(0).unwrap();
    let mut pi = pool.acquire_to(1).unwrap();
    assert_eq!(pool.status().active, 2);
    assert_eq!(
        codex.ask(RuntimePrompt::text("hello")).unwrap().text,
        "codex:hello:1"
    );
    assert_eq!(
        codex.ask(RuntimePrompt::text("again")).unwrap().text,
        "codex:again:2"
    );
    assert_eq!(
        pi.ask(RuntimePrompt::text("hello")).unwrap().text,
        "pi:hello:1"
    );
    assert_eq!(
        pi.ask(RuntimePrompt::text("again")).unwrap().text,
        "pi:again:2"
    );
    codex.finish().unwrap();
    pi.finish().unwrap();
    assert!(pool.shutdown(ShutdownMode::Drain).close_errors.is_empty());
}

#[test]
fn v2_rejects_unknown_runtime_and_non_text_prompts() {
    let program = env!("CARGO_BIN_EXE_mock_runtime");
    let cwd = std::env::current_dir().unwrap();
    let unknown =
        json!({"apiVersion":2,"agents":[{"runtime":"unknown","program":program,"cwd":cwd}]});
    assert!(build_pool(&unknown.to_string()).is_err());
    let options = json!({"apiVersion":2,"agents":[{"runtime":"piRpc","program":program,"args":["pi"],"cwd":cwd}]});
    let mut pool = build_pool(&options.to_string()).unwrap();
    let mut lease = pool.acquire().unwrap();
    let prompt = RuntimePrompt {
        content: vec![json!({"type":"image","data":"..."})],
        activity: None,
        stream: None,
    };
    assert!(lease.ask(prompt).is_err());
    assert_eq!(
        lease.ask(RuntimePrompt::text("valid")).unwrap().text,
        "pi:valid:1"
    );
    lease.finish().unwrap();
    let _ = pool.shutdown(ShutdownMode::Drain);
}

#[test]
fn acp_configuration_works_in_both_api_versions() {
    let cwd = std::env::current_dir().unwrap();
    for version in [1, 2] {
        let agent = if version == 1 {
            json!({"program":"lazy-acp-process","cwd":cwd})
        } else {
            json!({"runtime":"acp","program":"lazy-acp-process","cwd":cwd})
        };
        let options = json!({"apiVersion":version,"agents":[agent]});
        let mut pool = build_pool(&options.to_string()).unwrap();
        assert_eq!(pool.status().active, 0);
        let _ = pool.shutdown(ShutdownMode::CancelPending);
    }
}

#[test]
fn native_workers_handle_cancellation_and_reuse() {
    let program = env!("CARGO_BIN_EXE_mock_runtime");
    let cwd = std::env::current_dir().unwrap();
    let options = json!({
        "apiVersion": 2,
        "maxQueued": 4,
        "agents": [
            {"runtime":"codexAppServer","program":program,"args":["codex"],"cwd":cwd},
            {"runtime":"piRpc","program":program,"args":["pi"],"cwd":cwd}
        ]
    });
    let mut pool = build_pool(&options.to_string()).unwrap();
    let mut codex = pool.acquire_to(0).unwrap();
    let cancellation = agentpools::CancellationToken::default();
    cancellation.cancel();
    let err = codex.ask_with_cancellation(RuntimePrompt::text("cancel me"), cancellation);
    assert!(err.is_err());
    let res = codex.ask(RuntimePrompt::text("after cancel")).unwrap();
    assert!(res.text.contains("after cancel"));
    codex.finish().unwrap();

    let mut pi = pool.acquire_to(1).unwrap();
    let cancellation = agentpools::CancellationToken::default();
    cancellation.cancel();
    let err = pi.ask_with_cancellation(RuntimePrompt::text("cancel pi"), cancellation);
    assert!(err.is_err());
    let res = pi.ask(RuntimePrompt::text("after pi cancel")).unwrap();
    assert!(res.text.contains("after pi cancel"));
    pi.finish().unwrap();

    assert!(pool.shutdown(ShutdownMode::Drain).close_errors.is_empty());
}

#[test]
fn codex_mid_turn_cancel_returns_promptly_and_reuses_lease() {
    // The mock sleeps 3s before acking `turn/start` for `wait:*` prompts.
    // Cancelling mid-turn must interrupt the wait promptly (not after the full
    // delay), record a `cancelled` marker, and close the session; the lease
    // stays usable because the next ask transparently reopens the session
    // (close-on-cancel is the approved cross-backend contract, cf. the ACP
    // `cancellation_sends_acp_cancel_and_closes_session` test).
    let program = env!("CARGO_BIN_EXE_mock_runtime");
    let cwd = std::env::current_dir().unwrap();
    let options = json!({
        "apiVersion": 2,
        "maxQueued": 4,
        "agents": [
            {"runtime":"codexAppServer","program":program,"args":["codex"],"cwd":cwd}
        ]
    });
    let mut pool = build_pool(&options.to_string()).unwrap();
    let mut lease = pool.acquire().unwrap();

    let token = CancellationToken::default();
    let canceller = token.clone();
    let (sender, result) = std::sync::mpsc::channel();
    let mut prompt = RuntimePrompt::text("wait:hello");
    let sink = activity_sink();
    prompt.activity = Some(sink.clone());
    std::thread::scope(|scope| {
        scope.spawn(move || {
            let started = std::time::Instant::now();
            let outcome = lease.ask_with_cancellation(prompt, token);
            let elapsed = started.elapsed();
            let markers = drain_activity(&sink)
                .iter()
                .map(|event| event.kind)
                .collect::<Vec<_>>();
            let reuse = lease
                .ask(RuntimePrompt::text("again"))
                .map(|response| response.text);
            sender
                .send((elapsed, outcome, markers, reuse, lease))
                .unwrap();
        });
        std::thread::sleep(std::time::Duration::from_millis(300));
        canceller.cancel();
    });
    let (elapsed, outcome, markers, reuse, lease) = result
        .recv_timeout(std::time::Duration::from_secs(30))
        .unwrap();
    assert!(
        elapsed < std::time::Duration::from_millis(2500),
        "cancel did not interrupt the active ask promptly: {elapsed:?}"
    );
    assert!(
        matches!(outcome, Err(TaskError::Run { .. })),
        "expected TaskError::Run after cancel-close, got {outcome:?}"
    );
    assert!(
        markers.contains(&"cancelled"),
        "expected a cancelled marker, got {markers:?}"
    );
    // Lease reusable: cancel closes the session, so the next ask reopens it.
    // Standalone sessions own their process, therefore reopening respawns it
    // and the mock turn counter restarts at 1. (Production uses sharedProcess,
    // where only the thread is replaced.) What matters: the same lease keeps
    // working with correct results.
    assert_eq!(reuse.unwrap(), "codex:again:1");
    lease.finish().unwrap();
    assert!(pool.shutdown(ShutdownMode::Drain).close_errors.is_empty());
}

#[test]
fn codex_and_acp_support_unified_mcp_configurations() {
    let program = env!("CARGO_BIN_EXE_mock_runtime");
    let cwd = std::env::current_dir().unwrap();

    // 1. Codex with array of MCP servers
    let options_array = json!({
        "apiVersion": 2,
        "agents": [
            {
                "runtime": "codexAppServer",
                "program": program,
                "args": ["codex"],
                "cwd": cwd,
                "mcpServers": [
                    {
                        "name": "sqlite",
                        "command": "uvx",
                        "args": ["mcp-server-sqlite"]
                    },
                    {
                        "name": "remote-api",
                        "type": "http",
                        "url": "https://mcp.example.com",
                        "headers": [{"name": "Authorization", "value": "Bearer token"}]
                    }
                ]
            }
        ]
    });
    let mut pool = build_pool(&options_array.to_string()).unwrap();
    let mut lease = pool.acquire().unwrap();
    let res = lease.ask(RuntimePrompt::text("query-db")).unwrap();
    // mock_runtime echoes mcp count from thread_id
    assert_eq!(res.text, "codex:query-db:1:mcp-2");
    lease.finish().unwrap();
    assert!(pool.shutdown(ShutdownMode::Drain).close_errors.is_empty());

    // 2. Codex with dictionary format (standard Codex style)
    let options_dict = json!({
        "apiVersion": 2,
        "agents": [
            {
                "runtime": "codexAppServer",
                "program": program,
                "args": ["codex"],
                "cwd": cwd,
                "mcpServers": {
                    "tool_one": {
                        "command": "npx",
                        "args": ["tool-one"]
                    }
                }
            }
        ]
    });
    let mut pool = build_pool(&options_dict.to_string()).unwrap();
    let mut lease = pool.acquire().unwrap();
    let res = lease.ask(RuntimePrompt::text("run-tool")).unwrap();
    assert_eq!(res.text, "codex:run-tool:1:mcp-1");
    lease.finish().unwrap();
    assert!(pool.shutdown(ShutdownMode::Drain).close_errors.is_empty());

    // 3. ACP accepting dictionary format and normalizing it
    let options_acp = json!({
        "apiVersion": 2,
        "agents": [
            {
                "runtime": "acp",
                "program": "lazy-acp-process",
                "cwd": cwd,
                "mcpServers": {
                    "sqlite": {
                        "command": "uvx",
                        "args": ["mcp-server-sqlite"]
                    }
                }
            }
        ]
    });
    let pool = build_pool(&options_acp.to_string()).unwrap();
    assert_eq!(pool.status().active, 0);

    // 4. Pi rejects mcpServers gracefully
    let options_pi = json!({
        "apiVersion": 2,
        "agents": [
            {
                "runtime": "piRpc",
                "program": program,
                "args": ["pi"],
                "cwd": cwd,
                "mcpServers": [
                    { "name": "sqlite", "command": "uvx" }
                ]
            }
        ]
    });
    let err = build_pool(&options_pi.to_string()).err().unwrap();
    assert!(err.contains("Pi RPC runtime does not currently support dynamic mcpServers"));
}

#[test]
fn rust_builder_api_configures_mcp_servers() {
    use agentpools::{PoolConfig, ShutdownMode};
    use agentpools_runtime::{McpServer, NativeConfig, RuntimeBackend, RuntimeConfig};

    let program = env!("CARGO_BIN_EXE_mock_runtime");
    let cwd = std::env::current_dir().unwrap();

    let mcp = McpServer::stdio("sqlite", "uvx")
        .with_arg("mcp-server-sqlite")
        .with_env("SQLITE_PATH", "./app.db");

    let config = NativeConfig::codex(program, cwd)
        .with_arg("codex")
        .with_mcp_server(mcp);

    let mut pool = agentpools::AgentPool::new(
        RuntimeBackend,
        RuntimeConfig::Native(config),
        PoolConfig {
            workers: 1,
            max_queued: 4,
        },
    )
    .unwrap();
    let mut lease = pool.acquire().unwrap();
    let res = lease.ask(RuntimePrompt::text("check")).unwrap();
    assert_eq!(res.text, "codex:check:1:mcp-1");
    lease.finish().unwrap();
    assert!(pool.shutdown(ShutdownMode::Drain).close_errors.is_empty());
}

#[test]
fn shared_codex_app_server_multiplexes_sessions() {
    let program = env!("CARGO_BIN_EXE_mock_runtime");
    let cwd = std::env::current_dir().unwrap();
    let options = json!({
        "apiVersion": 2,
        "sharedProcess": true,
        "maxQueued": 4,
        "agents": [
            {"runtime":"codexAppServer","program":program,"args":["codex"],"cwd":cwd,"ephemeral":true},
            {"runtime":"codexAppServer","program":program,"args":["codex"],"cwd":cwd,"ephemeral":true}
        ]
    });
    let mut pool = build_pool(&options.to_string()).unwrap();
    let mut w1 = pool.acquire_to(0).unwrap();
    let mut w2 = pool.acquire_to(1).unwrap();
    assert_eq!(pool.status().active, 2);

    let res1 = w1.ask(RuntimePrompt::text("task-1")).unwrap();
    assert_eq!(res1.text, "codex:task-1:1");

    let res2 = w2.ask(RuntimePrompt::text("task-2")).unwrap();
    assert_eq!(res2.text, "codex:task-2:2");

    w1.finish().unwrap();
    w2.finish().unwrap();
    assert!(pool.shutdown(ShutdownMode::Drain).close_errors.is_empty());
}

#[test]
fn codex_ephemeral_flag_is_configurable() {
    use agentpools::ShutdownMode;
    use agentpools_runtime::NativeConfig;

    let program = env!("CARGO_BIN_EXE_mock_runtime");
    let cwd = std::env::current_dir().unwrap();

    let cfg = NativeConfig::codex(program, cwd.clone()).with_ephemeral(false);
    let codex_cfg = cfg.to_codex_config();
    assert!(!codex_cfg.ephemeral);

    let options_true = json!({
        "apiVersion": 2,
        "agents": [
            {"runtime":"codexAppServer","program":program,"args":["codex"],"cwd":cwd,"ephemeral":true}
        ]
    });
    let mut pool = build_pool(&options_true.to_string()).unwrap();
    let mut lease = pool.acquire().unwrap();
    let res = lease.ask(RuntimePrompt::text("hello ephemeral")).unwrap();
    assert_eq!(res.text, "codex:hello ephemeral:1");
    lease.finish().unwrap();
    assert!(pool.shutdown(ShutdownMode::Drain).close_errors.is_empty());
}

#[test]
fn shared_acp_multiplexes_sessions_across_workers_in_v2() {
    let program = env!("CARGO_BIN_EXE_mock_runtime");
    let cwd = std::env::current_dir().unwrap();
    let log_path = std::env::temp_dir().join(format!(
        "agentpools-runtime-shared-acp-{}.log",
        std::process::id()
    ));
    let _ = std::fs::remove_file(&log_path);

    let options = json!({
        "apiVersion": 2,
        "sharedProcess": true,
        "maxQueued": 4,
        "agents": [
            {
                "runtime": "acp",
                "program": program,
                "args": ["acp"],
                "cwd": cwd,
                "env": {
                    "AGENTPOOLS_MOCK_LOG": log_path
                },
                "model": "gpt-5.4",
                "effort": "high",
                "configOptions": { "mode": "code" }
            },
            {
                "runtime": "acp",
                "program": program,
                "args": ["acp"],
                "cwd": cwd,
                "env": {
                    "AGENTPOOLS_MOCK_LOG": log_path
                },
                "model": "gpt-5.4",
                "effort": "medium",
                "configOptions": { "mode": "ask" }
            }
        ]
    });
    let mut pool = build_pool(&options.to_string()).unwrap();
    let mut w1 = pool.acquire_to(0).unwrap();
    let mut w2 = pool.acquire_to(1).unwrap();
    assert_eq!(pool.status().active, 2);

    assert_eq!(
        w1.ask(RuntimePrompt::text("worker-1")).unwrap().text,
        "mock:worker-1"
    );
    assert_eq!(
        w2.ask(RuntimePrompt::text("worker-2")).unwrap().text,
        "mock:worker-2"
    );

    w1.finish().unwrap();
    w2.finish().unwrap();
    assert!(
        pool.shutdown(agentpools::ShutdownMode::Drain)
            .close_errors
            .is_empty()
    );

    let log_lines = std::fs::read_to_string(&log_path)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .collect::<Vec<_>>();
    // Shared ACP process must initialize once while opening 2 sessions!
    assert_eq!(
        log_lines
            .iter()
            .filter(|msg| msg["method"] == "initialize")
            .count(),
        1
    );
    assert_eq!(
        log_lines
            .iter()
            .filter(|msg| msg["method"] == "session/new")
            .count(),
        2
    );
    let _ = std::fs::remove_file(log_path);
}

#[test]
fn shared_acp_v2_rejects_mismatched_profiles_upfront() {
    let program = env!("CARGO_BIN_EXE_mock_runtime");
    let cwd = std::env::current_dir().unwrap();
    let options = json!({
        "apiVersion": 2,
        "sharedProcess": true,
        "agents": [
            { "runtime": "acp", "program": program, "cwd": cwd, "args": ["acp", "--a"] },
            { "runtime": "acp", "program": program, "cwd": cwd, "args": ["acp", "--b"] }
        ]
    });
    let err = build_pool(&options.to_string()).err().unwrap();
    assert!(
        err.contains("agent 1: shared ACP sessions must use the same process"),
        "unexpected error: {err}"
    );
}

#[test]
fn shared_acp_v2_forwards_activity_details_and_usage() {
    use agentpools::{activity_sink, drain_activity};

    let program = env!("CARGO_BIN_EXE_mock_runtime");
    let cwd = std::env::current_dir().unwrap();
    let log_path = std::env::temp_dir().join(format!(
        "agentpools-runtime-shared-acp-usage-{}.log",
        std::process::id()
    ));
    let _ = std::fs::remove_file(&log_path);

    let options = json!({
        "apiVersion": 2,
        "sharedProcess": true,
        "agents": [
            {
                "runtime": "acp",
                "program": program,
                "args": ["acp"],
                "cwd": cwd,
                "env": {
                    "AGENTPOOLS_MOCK_LOG": log_path
                }
            }
        ]
    });
    let mut pool = build_pool(&options.to_string()).unwrap();
    let mut lease = pool.acquire().unwrap();
    let sink = activity_sink();
    let mut prompt = RuntimePrompt::text("analyze");
    prompt.activity = Some(sink.clone());

    let response = lease.ask(prompt).unwrap();
    assert_eq!(response.text, "mock:analyze");
    assert_eq!(
        response.usage,
        Some(json!({"inputTokens": 12, "outputTokens": 7, "totalTokens": 19}))
    );

    let events = drain_activity(&sink);
    assert!(
        events
            .iter()
            .any(|event| event.detail.as_deref() == Some("tool_call: search_docs"))
    );

    lease.finish().unwrap();
    assert!(
        pool.shutdown(agentpools::ShutdownMode::Drain)
            .close_errors
            .is_empty()
    );
    let _ = std::fs::remove_file(log_path);
}

#[test]
fn streaming_works_across_codex_pi_and_acp_and_early_close_cancels() {
    use agentpools::{CancellationToken, ShutdownMode, stream_channel_with_cancellation};
    use std::time::{Duration, Instant};

    let program = env!("CARGO_BIN_EXE_mock_runtime");
    let cwd = std::env::current_dir().unwrap();

    for shared_process in [false, true] {
        let options = json!({
            "apiVersion": 2,
            "sharedProcess": shared_process,
            "agents": [
                { "runtime": "codexAppServer", "program": program, "args": ["codex"], "cwd": cwd },
                { "runtime": "piRpc", "program": program, "args": ["pi"], "cwd": cwd },
                { "runtime": "acp", "program": program, "args": ["acp"], "cwd": cwd }
            ]
        });
        let mut pool = build_pool(&options.to_string()).unwrap();

        for (index, expected) in [(0, "codex:hello:1"), (1, "pi:hello:1"), (2, "mock:hello")] {
            let mut lease = pool.acquire_to(index).unwrap();
            let token = CancellationToken::default();
            let (tx, rx) = stream_channel_with_cancellation(64, token.clone());
            let pending = lease
                .start_ask_with_cancellation(RuntimePrompt::text("hello").with_stream(tx), token)
                .unwrap();
            let events: Vec<_> = rx.collect();
            let response = pending.wait().unwrap();
            assert_eq!(response.text, expected);
            let deltas: String = events
                .iter()
                .filter(|event| event.kind == "text_delta")
                .filter_map(|event| event.text.as_deref())
                .collect();
            assert_eq!(
                deltas, expected,
                "shared_process={shared_process} index={index}"
            );
            assert_eq!(events.first().map(|e| e.kind), Some("turn_started"));
            assert_eq!(events.last().map(|e| e.kind), Some("turn_ended"));
            lease.finish().unwrap();
        }

        // Closing the stream receiver early cancels an in-flight Codex turn promptly
        // and leaves the lease reusable.
        let mut lease = pool.acquire_to(0).unwrap();
        let token = CancellationToken::default();
        let (tx, rx) = stream_channel_with_cancellation(64, token.clone());
        let started = Instant::now();
        let pending = lease
            .start_ask_with_cancellation(RuntimePrompt::text("wait:hello").with_stream(tx), token)
            .unwrap();
        let first = rx.recv().expect("turn_started must arrive before delay");
        assert_eq!(first.kind, "turn_started");
        rx.close();
        let err = pending.wait().unwrap_err();
        assert!(started.elapsed() < Duration::from_secs(2));
        assert!(
            err.to_string().to_lowercase().contains("cancel"),
            "got: {err}"
        );
        let reused = lease.ask(RuntimePrompt::text("after-break")).unwrap();
        assert!(reused.text.starts_with("codex:after-break:"));
        lease.finish().unwrap();

        assert!(pool.shutdown(ShutdownMode::Drain).close_errors.is_empty());
    }
}

#[test]
fn acp_engine_defaults_to_shared_and_allows_explicit_multiprocess_override() {
    use agentpools::ShutdownMode;
    use std::collections::BTreeSet;

    let runtime_mock = env!("CARGO_BIN_EXE_mock_runtime");
    let cwd = std::env::current_dir().unwrap();

    // 1. Default sharedProcess (omitted => true): 2 workers share 1 PID and run concurrently.
    let shared_log = std::env::temp_dir().join(format!(
        "agentpools-runtime-eng-shared-{}.log",
        std::process::id()
    ));
    let _ = std::fs::remove_file(&shared_log);
    let default_opts = json!({
        "apiVersion": 2,
        "maxQueued": 4,
        "agents": [
            {
                "runtime": "acpEngine",
                "program": runtime_mock,
                "args": ["acp-engine"],
                "cwd": cwd,
                "engineRuntime": "codex-acp",
                "env": { "AGENTPOOLS_MOCK_LOG": shared_log }
            },
            {
                "runtime": "acpEngine",
                "program": runtime_mock,
                "args": ["acp-engine"],
                "cwd": cwd,
                "engineRuntime": "codex-acp",
                "env": { "AGENTPOOLS_MOCK_LOG": shared_log }
            }
        ]
    });
    let mut pool = build_pool(&default_opts.to_string()).unwrap();
    let mut w0 = pool.acquire_to(0).unwrap();
    let mut w1 = pool.acquire_to(1).unwrap();
    let (r0, r1) = std::thread::scope(|s| {
        let h0 = s.spawn(|| w0.ask(RuntimePrompt::text("sleep:200:one")).unwrap());
        let h1 = s.spawn(|| w1.ask(RuntimePrompt::text("sleep:200:two")).unwrap());
        (h0.join().unwrap(), h1.join().unwrap())
    });
    assert_eq!(r0.text, "eng:one");
    assert_eq!(r1.text, "eng:two");
    w0.finish().unwrap();
    w1.finish().unwrap();
    assert!(pool.shutdown(ShutdownMode::Drain).close_errors.is_empty());

    let shared_entries: Vec<serde_json::Value> = std::fs::read_to_string(&shared_log)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    let shared_pids: BTreeSet<u64> = shared_entries
        .iter()
        .filter_map(|e| e["pid"].as_u64())
        .collect();
    assert_eq!(shared_pids.len(), 1);
    let _ = std::fs::remove_file(shared_log);

    // 2. Explicit pool-level sharedProcess: false isolates into 2 processes.
    let iso_log = std::env::temp_dir().join(format!(
        "agentpools-runtime-eng-iso-{}.log",
        std::process::id()
    ));
    let _ = std::fs::remove_file(&iso_log);
    let iso_opts = json!({
        "apiVersion": 2,
        "sharedProcess": false,
        "agents": [
            {
                "runtime": "acpEngine",
                "program": runtime_mock,
                "args": ["acp-engine"],
                "cwd": cwd,
                "engineRuntime": "codex-acp",
                "env": { "AGENTPOOLS_MOCK_LOG": iso_log }
            },
            {
                "runtime": "acpEngine",
                "program": runtime_mock,
                "args": ["acp-engine"],
                "cwd": cwd,
                "engineRuntime": "codex-acp",
                "env": { "AGENTPOOLS_MOCK_LOG": iso_log }
            }
        ]
    });
    let mut iso_pool = build_pool(&iso_opts.to_string()).unwrap();
    let mut i0 = iso_pool.acquire_to(0).unwrap();
    let mut i1 = iso_pool.acquire_to(1).unwrap();
    assert_eq!(i0.ask(RuntimePrompt::text("a")).unwrap().text, "eng:a");
    assert_eq!(i1.ask(RuntimePrompt::text("b")).unwrap().text, "eng:b");
    i0.finish().unwrap();
    i1.finish().unwrap();
    assert!(
        iso_pool
            .shutdown(ShutdownMode::Drain)
            .close_errors
            .is_empty()
    );

    let iso_entries: Vec<serde_json::Value> = std::fs::read_to_string(&iso_log)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    let iso_pids: BTreeSet<u64> = iso_entries
        .iter()
        .filter_map(|e| e["pid"].as_u64())
        .collect();
    assert_eq!(iso_pids.len(), 2);
    let _ = std::fs::remove_file(iso_log);

    // 3. Per-agent sharedProcess: false + codexAppServer mixed pool + unified MCP normalization.
    let mixed_log = std::env::temp_dir().join(format!(
        "agentpools-runtime-eng-mixed-{}.log",
        std::process::id()
    ));
    let _ = std::fs::remove_file(&mixed_log);
    let mixed_opts = json!({
        "apiVersion": 2,
        "agents": [
            {
                "runtime": "acpEngine",
                "program": runtime_mock,
                "args": ["acp-engine"],
                "cwd": cwd,
                "engineRuntime": "codex-acp",
                "mcpServers": {
                    "sqlite": { "command": "uvx", "args": ["mcp-server-sqlite"] }
                },
                "env": { "AGENTPOOLS_MOCK_LOG": mixed_log }
            },
            {
                "runtime": "acpEngine",
                "program": runtime_mock,
                "args": ["acp-engine"],
                "cwd": cwd,
                "engineRuntime": "codex-acp",
                "sharedProcess": false,
                "env": { "AGENTPOOLS_MOCK_LOG": mixed_log }
            },
            {
                "runtime": "codexAppServer",
                "program": runtime_mock,
                "args": ["codex"],
                "cwd": cwd
            }
        ]
    });
    let mut mixed_pool = build_pool(&mixed_opts.to_string()).unwrap();
    let mut m0 = mixed_pool.acquire_to(0).unwrap();
    let mut m1 = mixed_pool.acquire_to(1).unwrap();
    let mut m2 = mixed_pool.acquire_to(2).unwrap();
    assert_eq!(m0.ask(RuntimePrompt::text("s")).unwrap().text, "eng:s");
    assert_eq!(m1.ask(RuntimePrompt::text("p")).unwrap().text, "eng:p");
    assert_eq!(m2.ask(RuntimePrompt::text("c")).unwrap().text, "codex:c:1");
    m0.finish().unwrap();
    m1.finish().unwrap();
    m2.finish().unwrap();
    assert!(
        mixed_pool
            .shutdown(ShutdownMode::Drain)
            .close_errors
            .is_empty()
    );

    let mixed_entries: Vec<serde_json::Value> = std::fs::read_to_string(&mixed_log)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    let mixed_pids: BTreeSet<u64> = mixed_entries
        .iter()
        .filter_map(|e| e["pid"].as_u64())
        .collect();
    assert_eq!(mixed_pids.len(), 2);
    let open_entry = mixed_entries
        .iter()
        .find(|e| e["method"] == "session/open")
        .unwrap();
    assert_eq!(open_entry["params"]["mcpServers"][0]["name"], "sqlite");
    let _ = std::fs::remove_file(mixed_log);
}
