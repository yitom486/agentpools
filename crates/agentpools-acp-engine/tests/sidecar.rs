use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use agentpools::{
    AgentPool, CancellationToken, ShutdownMode, TaskError, activity_sink, drain_activity,
    stream_channel_with_cancellation,
};
use agentpools_acp_engine::{
    AcpEngineBackend, AcpEngineConfig, AcpEnginePermissionHandler, AcpEnginePoolOptions,
    AcpEnginePrompt, SharedAcpEngineBackend,
};
use serde_json::{Value, json};

fn mock_bin() -> &'static str {
    env!("CARGO_BIN_EXE_agentpools-acp-engine-mock")
}

fn temp_log(name: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!(
        "agentpools-acp-engine-{name}-{}.log",
        std::process::id()
    ));
    let _ = std::fs::remove_file(&path);
    path
}

fn read_log(path: &PathBuf) -> Vec<Value> {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .collect()
}

fn unique_pids(entries: &[Value]) -> BTreeSet<u64> {
    entries
        .iter()
        .filter_map(|e| e.get("pid").and_then(Value::as_u64))
        .collect()
}

#[test]
fn shared_backend_multiplexes_parallel_sessions_over_one_process() {
    let cwd = std::env::current_dir().unwrap();
    let log_path = temp_log("shared-parallel");
    let options: AcpEnginePoolOptions = serde_json::from_value(json!({
        "apiVersion": 1,
        "maxQueued": 8,
        "agents": [
            {
                "program": mock_bin(),
                "cwd": cwd,
                "engineRuntime": "codex-acp",
                "env": { "AGENTPOOLS_MOCK_LOG": log_path }
            },
            {
                "program": mock_bin(),
                "cwd": cwd,
                "engineRuntime": "codex-acp",
                "env": { "AGENTPOOLS_MOCK_LOG": log_path }
            }
        ]
    }))
    .unwrap();
    let mut pool = options.build().unwrap();

    let mut w1 = pool.acquire_to(0).unwrap();
    let mut w2 = pool.acquire_to(1).unwrap();
    let started = Instant::now();
    let (r1, r2) = std::thread::scope(|s| {
        let h1 = s.spawn(|| w1.ask(AcpEnginePrompt::text("sleep:260:first")).unwrap());
        let h2 = s.spawn(|| w2.ask(AcpEnginePrompt::text("sleep:260:second")).unwrap());
        (h1.join().unwrap(), h2.join().unwrap())
    });
    let elapsed = started.elapsed();
    assert_eq!(r1.text, "eng:first");
    assert_eq!(r2.text, "eng:second");
    assert!(
        elapsed < Duration::from_millis(480),
        "expected true parallel execution on shared sidecar, took {elapsed:?}"
    );

    w1.finish().unwrap();
    w2.finish().unwrap();
    assert!(pool.shutdown(ShutdownMode::Drain).close_errors.is_empty());

    let entries = read_log(&log_path);
    assert_eq!(unique_pids(&entries).len(), 1);
    assert_eq!(
        entries
            .iter()
            .filter(|e| e["method"] == "client/connect")
            .count(),
        1
    );
    assert_eq!(
        entries
            .iter()
            .filter(|e| e["method"] == "session/open")
            .count(),
        2
    );
    // ephemeral: true + delete capability => calls session/delete, not session/close
    assert_eq!(
        entries
            .iter()
            .filter(|e| e["method"] == "session/delete")
            .count(),
        2
    );
    assert_eq!(
        entries
            .iter()
            .filter(|e| e["method"] == "session/close")
            .count(),
        0
    );
    let _ = std::fs::remove_file(log_path);
}

#[test]
fn shared_backend_groups_by_connection_profile_and_standalone_isolates() {
    let cwd = std::env::current_dir().unwrap();
    let log_shared = temp_log("grouped");
    let mut cfg_a = AcpEngineConfig::new(&cwd)
        .with_program(mock_bin())
        .with_engine_runtime("codex-acp")
        .with_env("AGENTPOOLS_MOCK_LOG", log_shared.to_string_lossy());
    let cfg_a2 = cfg_a.clone().with_model("default");
    let cfg_b = cfg_a.clone().with_engine_runtime("claude-sdk");
    cfg_a = cfg_a.with_effort("medium");

    let backend = SharedAcpEngineBackend::new();
    let mut pool = AgentPool::with_agents(
        vec![
            (backend.clone(), cfg_a),
            (backend.clone(), cfg_a2),
            (backend, cfg_b),
        ],
        8,
    )
    .unwrap();
    let mut l0 = pool.acquire_to(0).unwrap();
    let mut l1 = pool.acquire_to(1).unwrap();
    let mut l2 = pool.acquire_to(2).unwrap();
    assert_eq!(l0.ask(AcpEnginePrompt::text("p0")).unwrap().text, "eng:p0");
    assert_eq!(l1.ask(AcpEnginePrompt::text("p1")).unwrap().text, "eng:p1");
    assert_eq!(l2.ask(AcpEnginePrompt::text("p2")).unwrap().text, "eng:p2");
    l0.finish().unwrap();
    l1.finish().unwrap();
    l2.finish().unwrap();
    assert!(pool.shutdown(ShutdownMode::Drain).close_errors.is_empty());

    let shared_entries = read_log(&log_shared);
    // Profile A (workers 0 & 1) shares 1 PID; Profile B (worker 2) gets 1 PID => 2 PIDs total.
    assert_eq!(unique_pids(&shared_entries).len(), 2);
    assert_eq!(
        shared_entries
            .iter()
            .filter(|e| e["method"] == "client/connect")
            .count(),
        2
    );
    let _ = std::fs::remove_file(log_shared);

    // Explicit standalone 1:1 backend launches separate PIDs even for identical profiles.
    let log_standalone = temp_log("standalone");
    let standalone_opts: AcpEnginePoolOptions = serde_json::from_value(json!({
        "apiVersion": 1,
        "agents": [
            {
                "program": mock_bin(),
                "cwd": cwd,
                "engineRuntime": "codex-acp",
                "env": { "AGENTPOOLS_MOCK_LOG": log_standalone }
            },
            {
                "program": mock_bin(),
                "cwd": cwd,
                "engineRuntime": "codex-acp",
                "env": { "AGENTPOOLS_MOCK_LOG": log_standalone }
            }
        ]
    }))
    .unwrap();
    let mut standalone_pool = standalone_opts.build_standalone().unwrap();
    let mut s0 = standalone_pool.acquire_to(0).unwrap();
    let mut s1 = standalone_pool.acquire_to(1).unwrap();
    assert_eq!(
        s0.ask(AcpEnginePrompt::text("one")).unwrap().text,
        "eng:one"
    );
    assert_eq!(
        s1.ask(AcpEnginePrompt::text("two")).unwrap().text,
        "eng:two"
    );
    s0.finish().unwrap();
    s1.finish().unwrap();
    assert!(
        standalone_pool
            .shutdown(ShutdownMode::Drain)
            .close_errors
            .is_empty()
    );
    assert_eq!(unique_pids(&read_log(&log_standalone)).len(), 2);
    let _ = std::fs::remove_file(log_standalone);
}

#[test]
fn negotiates_model_effort_mode_and_boolean_config_and_rejects_mismatch() {
    let cwd = std::env::current_dir().unwrap();
    let ok_cfg = AcpEngineConfig::new(&cwd)
        .with_program(mock_bin())
        .with_model("gpt-5.4")
        .with_effort("high")
        .with_mode("code")
        .with_config_option("auto_edit", json!(true));
    let mut pool = AgentPool::new(
        SharedAcpEngineBackend::new(),
        ok_cfg,
        agentpools::PoolConfig {
            workers: 1,
            max_queued: 4,
        },
    )
    .unwrap();
    let mut lease = pool.acquire().unwrap();
    assert_eq!(
        lease.ask(AcpEnginePrompt::text("hi")).unwrap().text,
        "eng:hi"
    );
    lease.finish().unwrap();
    assert!(pool.shutdown(ShutdownMode::Drain).close_errors.is_empty());

    let bad_cfg = AcpEngineConfig::new(&cwd)
        .with_program(mock_bin())
        .with_model("force-fallback");
    let mut bad_pool = AgentPool::new(
        AcpEngineBackend,
        bad_cfg,
        agentpools::PoolConfig {
            workers: 1,
            max_queued: 4,
        },
    )
    .unwrap();
    let err = match bad_pool.acquire() {
        Ok(_) => panic!("expected mismatch error"),
        Err(err) => err,
    };
    assert!(
        err.to_string().contains("requested model force-fallback"),
        "unexpected mismatch error: {err}"
    );
    let _ = bad_pool.shutdown(ShutdownMode::Force);
}

struct CustomApprove;

impl AcpEnginePermissionHandler for CustomApprove {
    fn handle(&self, params: &Value) -> Value {
        let opt = params
            .pointer("/options/0/optionId")
            .and_then(Value::as_str)
            .unwrap_or("opt-allow");
        json!({ "outcome": "selected", "optionId": opt })
    }
}

#[test]
fn permissions_and_elicitations_are_handled_without_stalling() {
    let cwd = std::env::current_dir().unwrap();

    // 1. Default deny
    let deny_cfg = AcpEngineConfig::new(&cwd).with_program(mock_bin());
    let mut deny_pool = AgentPool::new(
        SharedAcpEngineBackend::new(),
        deny_cfg,
        agentpools::PoolConfig {
            workers: 1,
            max_queued: 4,
        },
    )
    .unwrap();
    let mut lease = deny_pool.acquire().unwrap();
    assert_eq!(
        lease.ask(AcpEnginePrompt::text("perm:shell")).unwrap().text,
        "perm:cancelled"
    );
    assert_eq!(
        lease
            .ask(AcpEnginePrompt::text("elicit:form"))
            .unwrap()
            .text,
        "elicit:cancel"
    );
    lease.finish().unwrap();
    assert!(
        deny_pool
            .shutdown(ShutdownMode::Drain)
            .close_errors
            .is_empty()
    );

    // 2. auto_approve_permissions respects nonAutoApprovable
    let auto_cfg = AcpEngineConfig::new(&cwd)
        .with_program(mock_bin())
        .with_auto_approve_permissions(true);
    let mut auto_pool = AgentPool::new(
        SharedAcpEngineBackend::new(),
        auto_cfg,
        agentpools::PoolConfig {
            workers: 1,
            max_queued: 4,
        },
    )
    .unwrap();
    let mut lease = auto_pool.acquire().unwrap();
    assert_eq!(
        lease.ask(AcpEnginePrompt::text("perm:shell")).unwrap().text,
        "perm:selected:opt-allow"
    );
    assert_eq!(
        lease
            .ask(AcpEnginePrompt::text("perm-nonauto:shell"))
            .unwrap()
            .text,
        "perm:cancelled"
    );
    lease.finish().unwrap();
    assert!(
        auto_pool
            .shutdown(ShutdownMode::Drain)
            .close_errors
            .is_empty()
    );

    // 3. Explicit permission_handler overrides auto_approve
    let mut custom_cfg = AcpEngineConfig::new(&cwd).with_program(mock_bin());
    custom_cfg.permission_handler = Some(Arc::new(CustomApprove));
    let mut custom_pool = AgentPool::new(
        AcpEngineBackend,
        custom_cfg,
        agentpools::PoolConfig {
            workers: 1,
            max_queued: 4,
        },
    )
    .unwrap();
    let mut lease = custom_pool.acquire().unwrap();
    assert_eq!(
        lease
            .ask(AcpEnginePrompt::text("perm-nonauto:shell"))
            .unwrap()
            .text,
        "perm:selected:opt-allow"
    );
    lease.finish().unwrap();
    assert!(
        custom_pool
            .shutdown(ShutdownMode::Drain)
            .close_errors
            .is_empty()
    );
}

#[test]
fn streaming_activity_multimodal_blocks_and_mid_turn_cancel_work() {
    let cwd = std::env::current_dir().unwrap();

    // Standalone sanity check
    let standalone_opts = serde_json::from_value::<AcpEnginePoolOptions>(json!({
        "apiVersion": 1,
        "agents": [{ "program": mock_bin(), "cwd": cwd }]
    }))
    .unwrap();
    let mut standalone_pool = standalone_opts.build_standalone().unwrap();
    let mut s_lease = standalone_pool.acquire().unwrap();
    assert_eq!(
        s_lease
            .ask(AcpEnginePrompt::text("standalone-check"))
            .unwrap()
            .text,
        "eng:standalone-check"
    );
    s_lease.finish().unwrap();
    assert!(
        standalone_pool
            .shutdown(ShutdownMode::Drain)
            .close_errors
            .is_empty()
    );

    // Streaming + multimodal + activity on SharedAcpEngineBackend
    let cfg = AcpEngineConfig::new(&cwd).with_program(mock_bin());
    let mut pool = AgentPool::new(
        SharedAcpEngineBackend::new(),
        cfg,
        agentpools::PoolConfig {
            workers: 1,
            max_queued: 4,
        },
    )
    .unwrap();
    let mut lease = pool.acquire().unwrap();

    let token = CancellationToken::default();
    let (tx, rx) = stream_channel_with_cancellation(64, token.clone());
    let sink = activity_sink();
    let prompt = AcpEnginePrompt::from_content(vec![
        json!({ "type": "text", "text": "analyze" }),
        json!({ "type": "image", "mimeType": "image/png", "data": "QUJD" }),
    ])
    .with_activity(sink.clone())
    .with_stream(tx);
    let pending = lease.start_ask_with_cancellation(prompt, token).unwrap();
    let events: Vec<_> = rx.collect();
    let response = pending.wait().unwrap();
    assert_eq!(response.text, "eng:analyze+blocks=1");
    assert_eq!(response.stop_reason, "end_turn");
    assert_eq!(
        response.usage,
        Some(json!({ "inputTokens": 10, "outputTokens": 5, "totalTokens": 15 }))
    );
    let deltas: String = events
        .iter()
        .filter(|e| e.kind == "text_delta")
        .filter_map(|e| e.text.as_deref())
        .collect();
    assert_eq!(deltas, "eng:analyze+blocks=1");
    assert!(events.iter().any(|e| e.kind == "thought_delta"));
    assert!(
        events
            .iter()
            .any(|e| e.kind == "tool_call" && e.detail.as_deref() == Some("tool_call: search_docs"))
    );
    let activity = drain_activity(&sink);
    assert_eq!(activity.first().map(|a| a.kind), Some("turn_started"));
    assert_eq!(activity.last().map(|a| a.kind), Some("turn_ended"));

    // Mid-turn cancel (sends session/cancel WITH id) and lease reuse
    let cancel_token = CancellationToken::default();
    let (tx2, rx2) = stream_channel_with_cancellation(64, cancel_token.clone());
    let started = Instant::now();
    let pending2 = lease
        .start_ask_with_cancellation(
            AcpEnginePrompt::text("wait:blocked").with_stream(tx2),
            cancel_token,
        )
        .unwrap();
    let first = rx2.recv().expect("turn_started arrives before wait");
    assert_eq!(first.kind, "turn_started");
    rx2.close();
    let err = pending2.wait().unwrap_err();
    assert!(started.elapsed() < Duration::from_secs(2));
    assert!(
        matches!(
            err,
            TaskError::Run {
                source: agentpools_acp_engine::AcpEngineError::Cancelled,
                ..
            }
        ),
        "got {err:?}"
    );
    assert_eq!(
        lease.ask(AcpEnginePrompt::text("after")).unwrap().text,
        "eng:after"
    );

    lease.finish().unwrap();
    assert!(pool.shutdown(ShutdownMode::Drain).close_errors.is_empty());
}

#[test]
fn shared_backend_recovers_once_when_sidecar_returns_not_connected() {
    let cwd = std::env::current_dir().unwrap();
    let flag_path = std::env::temp_dir().join(format!(
        "agentpools-acp-engine-disconnect-{}.flag",
        std::process::id()
    ));
    let _ = std::fs::remove_file(&flag_path);
    let log_path = temp_log("reconnect");

    let backend = SharedAcpEngineBackend::new();
    let base_cfg = AcpEngineConfig::new(&cwd)
        .with_program(mock_bin())
        .with_env("AGENTPOOLS_MOCK_LOG", log_path.to_string_lossy())
        .with_env(
            "AGENTPOOLS_MOCK_DISCONNECT_FLAG",
            flag_path.to_string_lossy(),
        );
    // Seed flag first so worker 0 opens, then remove flag so worker 1 gets -32002 on reused sidecar!
    std::fs::write(&flag_path, "ready").unwrap();
    let mut pool = AgentPool::with_agents(
        vec![(backend.clone(), base_cfg.clone()), (backend, base_cfg)],
        4,
    )
    .unwrap();
    let mut w0 = pool.acquire_to(0).unwrap();
    assert_eq!(w0.ask(AcpEnginePrompt::text("ok")).unwrap().text, "eng:ok");

    // Next session/open on the same reused sidecar hits -32002 once and auto-recovers.
    std::fs::remove_file(&flag_path).unwrap();
    let mut w1 = pool.acquire_to(1).unwrap();
    assert_eq!(
        w1.ask(AcpEnginePrompt::text("recovered")).unwrap().text,
        "eng:recovered"
    );

    w0.finish().unwrap();
    w1.finish().unwrap();
    assert!(pool.shutdown(ShutdownMode::Drain).close_errors.is_empty());

    let entries = read_log(&log_path);
    assert_eq!(unique_pids(&entries).len(), 2);
    assert_eq!(
        entries
            .iter()
            .filter(|e| e["method"] == "client/connect")
            .count(),
        2
    );
    let _ = std::fs::remove_file(flag_path);
    let _ = std::fs::remove_file(log_path);
}

#[test]
fn code_mode_accepts_boolean_or_string_and_serializes_protocol_literal() {
    let cwd = std::env::current_dir().unwrap();
    let log_path = temp_log("code-mode");
    let options: AcpEnginePoolOptions = serde_json::from_value(json!({
        "apiVersion": 1,
        "maxQueued": 4,
        "agents": [
            {
                "program": mock_bin(),
                "cwd": cwd,
                "engineRuntime": "pi-native",
                "codeMode": true,
                "env": { "AGENTPOOLS_MOCK_LOG": log_path }
            },
            {
                "program": mock_bin(),
                "cwd": cwd,
                "engineRuntime": "pi-native",
                "codeMode": "off",
                "env": { "AGENTPOOLS_MOCK_LOG": log_path }
            },
            {
                "program": mock_bin(),
                "cwd": cwd,
                "engineRuntime": "pi-native",
                "codeMode": "on",
                "env": { "AGENTPOOLS_MOCK_LOG": log_path }
            }
        ]
    }))
    .unwrap();
    let mut pool = options.build().unwrap();
    for idx in 0..3 {
        let mut worker = pool.acquire_to(idx).unwrap();
        assert_eq!(
            worker.ask(AcpEnginePrompt::text("hi")).unwrap().text,
            "eng:hi"
        );
        worker.finish().unwrap();
    }
    assert!(pool.shutdown(ShutdownMode::Drain).close_errors.is_empty());

    let entries = read_log(&log_path);
    let modes: Vec<Option<String>> = entries
        .iter()
        .filter(|e| e["method"] == "session/open")
        .map(|e| {
            e.pointer("/params/codeMode")
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .collect();
    assert_eq!(
        modes,
        vec![
            Some("on".to_owned()),
            Some("off".to_owned()),
            Some("on".to_owned()),
        ]
    );

    let invalid: Result<AcpEnginePoolOptions, _> = serde_json::from_value(json!({
        "apiVersion": 1,
        "agents": [{
            "program": mock_bin(),
            "cwd": cwd,
            "codeMode": "invalid"
        }]
    }));
    assert!(invalid.is_err());

    let _ = std::fs::remove_file(log_path);
}

fn verify_cancel<B>(mut pool: AgentPool<B>, mode: &str)
where
    B: agentpools::AgentBackend<
            Request = AcpEnginePrompt,
            Response = agentpools_acp_engine::AcpEngineResponse,
            Error = agentpools_acp_engine::AcpEngineError,
        >,
{
    let mut a = pool.acquire_to(0).unwrap();
    let mut b = pool.acquire_to(1).unwrap();
    let token = CancellationToken::default();
    let (tx, rx) = stream_channel_with_cancellation(64, token.clone());
    let pending = a
        .start_ask_with_cancellation(
            AcpEnginePrompt::text(format!("wait:{mode}")).with_stream(tx),
            token.clone(),
        )
        .unwrap();
    let first = rx.recv().unwrap();
    assert_eq!(first.kind, "turn_started");
    token.cancel();
    assert_eq!(
        b.ask(AcpEnginePrompt::text("neighbor")).unwrap().text,
        "eng:neighbor"
    );
    let err = pending.wait().unwrap_err();
    assert!(
        matches!(
            err,
            TaskError::Run {
                source: agentpools_acp_engine::AcpEngineError::CancelUnconfirmed,
                ..
            }
        ),
        "unexpected outcome {err:?}"
    );
    while let Some(event) = rx.recv() {
        assert_ne!(event.kind, "cancelled");
    }
    assert_eq!(
        a.ask(AcpEnginePrompt::text("retry")).unwrap().text,
        "eng:retry"
    );
    assert_eq!(
        b.ask(AcpEnginePrompt::text("other")).unwrap().text,
        "eng:other"
    );
    a.finish_and_reset().unwrap();
    b.finish_and_reset().unwrap();
    assert!(pool.shutdown(ShutdownMode::Drain).close_errors.is_empty());
}

fn cancel_options() -> AcpEnginePoolOptions {
    let cfg = json!({"program": mock_bin(), "cwd": std::env::current_dir().unwrap(),
        "engineRuntime": "codex-native", "timeouts": {"closeMs": 250}});
    serde_json::from_value(json!({"apiVersion":1,"maxQueued":8,"agents":[cfg,cfg]})).unwrap()
}

#[test]
fn shared_cancel_ack_alone_cannot_confirm_stop() {
    verify_cancel(cancel_options().build().unwrap(), "ack-only");
}

#[test]
fn standalone_cancel_ack_alone_cannot_confirm_stop() {
    verify_cancel(cancel_options().build_standalone().unwrap(), "ack-only");
}

#[test]
fn ordinary_completion_after_cancel_is_not_a_stop_confirmation() {
    verify_cancel(cancel_options().build().unwrap(), "late-success");
    verify_cancel(cancel_options().build_standalone().unwrap(), "late-success");
}

#[test]
fn fresh_lease_rejects_saved_session() {
    let mut options = cancel_options();
    options.agents[0].resume_session_id = Some("prior".into());
    let mut pool = options.build().unwrap();
    assert!(matches!(
        pool.request_fresh_lease(Some(0)).unwrap().wait(),
        Err(agentpools::AcquireError::ResumeConfigured)
    ));
    pool.shutdown(ShutdownMode::Drain);
}
