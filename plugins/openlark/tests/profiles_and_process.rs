//! End-to-end tests for unified multi-profile coexistence (`channel.v2` + `calendar.v1` +
//! `workspace_ops.v1` over ONE gateway connection), PR #10 gate follow-up fixes, and the real
//! `steve-plugin-openlark` binary (`StartupBootstrap` Unix socket `0600` + loopback WS).

mod common;

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Write};
use std::process::{ChildStderr, Command, Stdio};
use std::time::Duration;

use serde_json::{Value, json};
use steve_channel_api::{
    CHANNEL_PROTOCOL_VERSION, ChannelDriver, ChannelErrorCode, IdentityKeyKind, PrincipalRef, ProfileCallReq, RawJson,
    StartupBootstrap, TenantKind,
};
use steve_channel_conformance::{ConformanceConfig, ConformanceSuite};
use steve_channel_wire::{UnixChannelServer, WireChannelDriver, WireTiming};
use steve_plugin_openlark::driver::OpenLarkDriver;
use tokio::sync::watch;

use common::{GW_TOKEN, GatewayState, HUB_TOKEN, MockGateway, PEER, SPACE_OC_ID, TENANT_NAME, unique_socket_path};

fn raw_json(v: Value) -> RawJson {
    RawJson::from_str(&v.to_string()).unwrap()
}

fn parse_raw(raw: &RawJson) -> Value {
    serde_json::to_value(raw).unwrap()
}

/// Deterministically waits for the child binary to log its readiness marker on `stderr`
/// (and continues draining `stderr` in a background thread so the pipe never fills).
async fn wait_for_stderr_ready(stderr: ChildStderr, marker: &'static str) {
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel::<Result<(), String>>();
    std::thread::spawn(move || {
        let mut reader = BufReader::new(stderr);
        let mut line = String::new();
        let mut tx = Some(ready_tx);
        let mut captured = String::new();
        loop {
            line.clear();
            match reader.read_line(&mut line) {
                Ok(0) => {
                    if let Some(t) = tx.take() {
                        let _ = t.send(Err(format!("child stderr reached EOF before seeing `{marker}`:\n{captured}")));
                    }
                    break;
                }
                Ok(_) => {
                    if tx.is_some() {
                        captured.push_str(&line);
                        if line.contains(marker)
                            && let Some(t) = tx.take()
                        {
                            let _ = t.send(Ok(()));
                        }
                    }
                }
                Err(e) => {
                    if let Some(t) = tx.take() {
                        let _ = t.send(Err(format!("stderr read error before `{marker}`: {e}")));
                    }
                    break;
                }
            }
        }
    });
    tokio::time::timeout(Duration::from_secs(5), ready_rx)
        .await
        .expect("timed out waiting for plugin readiness marker on stderr")
        .expect("stderr watcher exited unexpectedly")
        .unwrap();
}

#[tokio::test]
async fn single_connection_serves_im_calendar_and_workspace_ops_including_pr10_fixes() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = GatewayState::full();
    state.custom_rpc.insert(
        "calendar.calendars.list".into(),
        json!({
            "calendars": [
                {"id": "cal_primary", "name": "Ada", "kind": "primary", "role": "owner", "own": true, "shown": true, "timezone": "UTC"}
            ]
        }),
    );
    state.custom_rpc.insert(
        "calendar.events.list".into(),
        json!({
            "events": [
                {"id": "ev_1", "key": {"uid": "uid-1", "original_time_ms": 0}, "title": "Design Sync", "start_ms": 1_700_000_000_000_i64, "end_ms": 1_700_000_900_000_i64, "status": "confirmed", "rsvp": "accept"}
            ]
        }),
    );
    state.custom_rpc.insert(
        "search.docs".into(),
        json!({
            "items": [
                {"token": "fld_shared", "kind": "folder", "doc_type": "shortcut", "title": "Shared Folder"},
                {"token": "wik_page", "kind": "wiki", "doc_type": "shortcut", "title": "Wiki Note"},
                {"token": "sht_q4", "obj_type": "Sheet", "title": "Q4 Plan"}
            ]
        }),
    );
    state.custom_rpc.insert(
        "docs.meta".into(),
        json!({
            "token": "sht_q4",
            "obj_type": "sheet",
            "title": "Q4 Plan",
            "url": "https://acme.feishu.cn/sheets/sht_q4"
        }),
    );
    state.custom_rpc.insert(
        "wiki.path".into(),
        json!({
            "space": {"id": "sp1", "name": "Eng"},
            "nodes": [{"space": "sp1", "token": "wikcn1", "title": "Arch"}]
        }),
    );
    state.custom_rpc.insert(
        "meetings.ai_summary".into(),
        json!({ "meeting_id": "99", "available": true, "key_points": "Ship v2" }),
    );

    let gw = MockGateway::start(state).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);

    let sock = unique_socket_path(dir.path());
    let _server = UnixChannelServer::bind(&sock, driver).unwrap();
    let client = WireChannelDriver::connect_unix(&sock, WireTiming::default()).await.unwrap();

    // 1. Handshake confirms unified provider realm, enterprise tenant classification, org profile,
    //    cross-app identity keys, and all 3 profiles.
    let hello = client.hello().await.unwrap();
    assert_eq!(hello.realm.as_str(), "lark-acme");
    assert_eq!(hello.tenant.kind, TenantKind::Enterprise);
    assert_eq!(hello.tenant.name.as_deref(), Some(TENANT_NAME));
    assert_eq!(hello.tenant.verified_domains, vec!["acme.example".to_string()]);
    assert!(hello.self_org_profile.is_some());
    assert!(hello.self_principal.cross_app_keys.iter().any(|k| k.kind == IdentityKeyKind::UnionId));
    assert!(hello.self_principal.cross_app_keys.iter().any(|k| k.kind == IdentityKeyKind::Email));
    let profile_ids: Vec<&str> = hello.profiles.iter().map(|p| p.id.as_str()).collect();
    assert_eq!(profile_ids, vec!["channel.v2", "calendar.v1", "workspace_ops.v1"]);

    // 2. Calendar profile works on the exact same connection.
    let cals = client
        .profile_call(ProfileCallReq {
            profile: "calendar.v1".into(),
            method: "cal.calendars.list".into(),
            arguments: raw_json(json!({})),
        })
        .await
        .unwrap();
    assert_eq!(parse_raw(&cals.result)["calendars"][0]["id"], "cal_primary");

    let evs = client
        .profile_call(ProfileCallReq {
            profile: "calendar.v1".into(),
            method: "cal.events.list".into(),
            arguments: raw_json(json!({
                "calendar": "cal_primary",
                "from_ms": 1_699_999_000_000_i64,
                "to_ms": 1_700_010_000_000_i64,
            })),
        })
        .await
        .unwrap();
    assert_eq!(parse_raw(&evs.result)["events"][0]["title"], "Design Sync");

    // 3. workspace_ops.v1 manifest + PR #10 fixes verified end-to-end over channel.v2 wire!
    let manifest = client
        .profile_call(ProfileCallReq {
            profile: "workspace_ops.v1".into(),
            method: "ops.manifest".into(),
            arguments: raw_json(json!({})),
        })
        .await
        .unwrap();
    assert_eq!(parse_raw(&manifest.result)["operations"].as_array().unwrap().len(), 57);

    // Fix 2: search_docs kind_hint resolves folder and falls back across doc_type/obj_type/kind.
    let sd = client
        .profile_call(ProfileCallReq {
            profile: "workspace_ops.v1".into(),
            method: "ops.call".into(),
            arguments: raw_json(json!({ "name": "search_docs", "arguments": { "query": "Plan" } })),
        })
        .await
        .unwrap();
    let sd_refs: Vec<String> = parse_raw(&sd.result)["references"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|r| r["external_id"].as_str().map(str::to_string))
        .collect();
    assert_eq!(sd_refs, vec!["drive_folder:fld_shared", "doc:kt:wiki:wik_page", "doc:kt:sheets:sht_q4"]);

    // Fix 1: decode_wiki_path_token accepts exact `/wiki/<token>` and rejects extra/reserved segments.
    client
        .profile_call(ProfileCallReq {
            profile: "workspace_ops.v1".into(),
            method: "wiki_path".into(),
            arguments: raw_json(json!({ "reference": "doc:url:https://acme.feishu.cn/wiki/wikcn1" })),
        })
        .await
        .unwrap();
    for bad_wiki in [
        "doc:url:https://acme.feishu.cn/foo/wiki/wikcn1",
        "doc:url:https://acme.feishu.cn/wiki/wikcn1/extra",
        "doc:url:https://acme.feishu.cn/wiki/space/123",
        "doc:url:https://acme.feishu.cn/wiki/settings",
    ] {
        let err = client
            .profile_call(ProfileCallReq {
                profile: "workspace_ops.v1".into(),
                method: "wiki_path".into(),
                arguments: raw_json(json!({ "reference": bad_wiki })),
            })
            .await
            .unwrap_err();
        assert_eq!(err.code, ChannelErrorCode::InvalidRequest, "expected rejection for {bad_wiki}");
    }

    // Fix 3: unused `meeting_id:` decode branch removed; only `meeting:<history_id>` accepted.
    client
        .profile_call(ProfileCallReq {
            profile: "workspace_ops.v1".into(),
            method: "meetings_ai_summary".into(),
            arguments: raw_json(json!({ "reference": "meeting:h1" })),
        })
        .await
        .unwrap();
    let bad_meeting = client
        .profile_call(ProfileCallReq {
            profile: "workspace_ops.v1".into(),
            method: "meetings_ai_summary".into(),
            arguments: raw_json(json!({ "reference": "meeting_id:99" })),
        })
        .await
        .unwrap_err();
    assert_eq!(bad_meeting.code, ChannelErrorCode::InvalidRequest);

    // Fix 4: docs_meta rejects unsafe URLs, unknown kinds, and bad tokens; normalizes aliases.
    client
        .profile_call(ProfileCallReq {
            profile: "workspace_ops.v1".into(),
            method: "docs_meta".into(),
            arguments: raw_json(json!({ "kind": "sheet", "token": "sht_q4" })),
        })
        .await
        .unwrap();
    for bad_meta in [
        json!({ "url": "javascript:alert(1)" }),
        json!({ "url": "http://user:pass@acme.feishu.cn/docx/1" }),
        json!({ "kind": "invalid_kind", "token": "tok1" }),
        json!({ "kind": "docx", "token": "bad:tok" }),
        json!({ "kind": "docx", "token": "bad tok" }),
    ] {
        let err = client
            .profile_call(ProfileCallReq {
                profile: "workspace_ops.v1".into(),
                method: "docs_meta".into(),
                arguments: raw_json(bad_meta.clone()),
            })
            .await
            .unwrap_err();
        assert_eq!(err.code, ChannelErrorCode::InvalidRequest, "expected rejection for {bad_meta}");
    }

    // Space metadata reports human/bot member split and canonical oc_ space id.
    let space = client.get_space(&SPACE_OC_ID.into()).await.unwrap();
    assert_eq!(space.space_id.as_str(), SPACE_OC_ID);
    assert_eq!(space.member_count, Some(3));
    assert_eq!(space.human_member_count, Some(2));
    assert_eq!(space.bot_member_count, Some(1));

    assert_eq!(gw.connection_count(), 1, "IM + calendar.v1 + workspace_ops.v1 MUST share ONE gateway connection");
    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn real_binary_startup_bootstrap_unix_socket_runs_conformance_smoke_and_exits_on_eof() {
    let dir = tempfile::tempdir().unwrap();
    let gw = MockGateway::start(GatewayState::full()).await;
    let sock = unique_socket_path(dir.path());
    let data_dir = dir.path().join("data");

    let mut child = Command::new(env!("CARGO_BIN_EXE_steve-plugin-openlark"))
        .arg("--bootstrap-stdin")
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn steve-plugin-openlark");

    let mut cfg_map = BTreeMap::new();
    cfg_map.insert("gateway_url".to_string(), format!("ws://{}", gw.addr));
    let mut secrets = BTreeMap::new();
    secrets.insert("gateway_token".to_string(), GW_TOKEN.to_string());
    let bootstrap = StartupBootstrap {
        protocol_version: CHANNEL_PROTOCOL_VERSION,
        socket_path: sock.display().to_string(),
        data_dir: data_dir.display().to_string(),
        config: cfg_map,
        secrets,
        enabled_capabilities: Vec::new(),
    };
    let mut stdin = child.stdin.take().unwrap();
    writeln!(stdin, "{}", serde_json::to_string(&bootstrap).unwrap()).unwrap();
    stdin.flush().unwrap();

    // Deterministically await the child binary's stderr readiness line (emitted after chmod 0600).
    let stderr = child.stderr.take().unwrap();
    wait_for_stderr_ready(stderr, "listening on unix://").await;
    assert!(sock.exists(), "unix socket must exist once readiness marker is emitted");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(std::fs::metadata(&sock).unwrap().permissions().mode() & 0o777, 0o600);
    }

    let cfg = ConformanceConfig::new(SPACE_OC_ID, PrincipalRef::human(PEER, "Bob"));
    let report = ConformanceSuite::run_unix(&sock, WireTiming::default(), None, &cfg).await.unwrap();
    eprintln!("{report}");
    report.assert_smoke_passed();
    assert!(report.passed_count() >= 10, "expected >=10 passed smoke cases, got {}", report.passed_count());

    // When STEVE_CONFORMANCE_BIN is provided, also run the standalone `steve-channel-conformance` CLI.
    if let Ok(cli_bin) = std::env::var("STEVE_CONFORMANCE_BIN") {
        let sock_str = sock.display().to_string();
        let output = tokio::task::spawn_blocking(move || {
            Command::new(&cli_bin)
                .args(["--unix", &sock_str, "--space", SPACE_OC_ID, "--peer", PEER, "--mode", "smoke"])
                .output()
        })
        .await
        .unwrap()
        .expect("run steve-channel-conformance CLI (--unix)");
        eprintln!(
            "CLI --unix stdout:\n{}\nCLI --unix stderr:\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(output.status.success(), "steve-channel-conformance CLI (--unix) failed: {}", output.status);
    }

    // Closing stdin ends the supervised plugin cleanly with exit code 0 and removes socket file.
    drop(stdin);
    let status = tokio::task::spawn_blocking(move || child.wait()).await.unwrap().unwrap();
    assert!(status.success(), "plugin did not exit cleanly on stdin EOF: {status}");
    assert!(!sock.exists(), "unix socket file should be cleaned up on graceful shutdown");
}

#[tokio::test]
async fn real_binary_loopback_ws_runs_conformance_smoke() {
    let dir = tempfile::tempdir().unwrap();
    let gw = MockGateway::start(GatewayState::full()).await;

    // Pick a free loopback port.
    let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = probe.local_addr().unwrap().port();
    drop(probe);

    let tok_file = dir.path().join("hub.token");
    std::fs::write(&tok_file, HUB_TOKEN).unwrap();
    let cfg_file = dir.path().join("config.json");
    std::fs::write(
        &cfg_file,
        serde_json::to_string(&json!({
            "gateway_url": format!("ws://{}", gw.addr),
            "gateway_token": GW_TOKEN,
        }))
        .unwrap(),
    )
    .unwrap();
    let data_dir = dir.path().join("data");

    let mut child = Command::new(env!("CARGO_BIN_EXE_steve-plugin-openlark"))
        .args([
            "--listen",
            &format!("127.0.0.1:{port}"),
            "--token-file",
            tok_file.to_str().unwrap(),
            "--config",
            cfg_file.to_str().unwrap(),
            "--data",
            data_dir.to_str().unwrap(),
            "--supervised",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn steve-plugin-openlark ws");

    let stderr = child.stderr.take().unwrap();
    wait_for_stderr_ready(stderr, "listening on ws://").await;

    let ws_url = format!("ws://127.0.0.1:{port}/ws");
    let cfg = ConformanceConfig::new(SPACE_OC_ID, PrincipalRef::human(PEER, "Bob"));
    let report = ConformanceSuite::run_ws(&ws_url, HUB_TOKEN, None, WireTiming::default(), None, &cfg)
        .await
        .expect("WS conformance must connect immediately once server reports listening");
    eprintln!("{report}");
    report.assert_smoke_passed();

    if let Ok(cli_bin) = std::env::var("STEVE_CONFORMANCE_BIN") {
        let ws_clone = ws_url.clone();
        let output = tokio::task::spawn_blocking(move || {
            Command::new(&cli_bin)
                .args([
                    "--ws",
                    &ws_clone,
                    "--token",
                    HUB_TOKEN,
                    "--space",
                    SPACE_OC_ID,
                    "--peer",
                    PEER,
                    "--mode",
                    "smoke",
                ])
                .output()
        })
        .await
        .unwrap()
        .expect("run steve-channel-conformance CLI (--ws)");
        eprintln!(
            "CLI --ws stdout:\n{}\nCLI --ws stderr:\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(output.status.success(), "steve-channel-conformance CLI (--ws) failed: {}", output.status);
    }

    drop(child.stdin.take());
    let status = tokio::task::spawn_blocking(move || child.wait()).await.unwrap().unwrap();
    assert!(status.success(), "ws plugin did not exit cleanly on stdin EOF: {status}");
}

#[cfg(unix)]
#[tokio::test]
async fn serve_unix_until_preserves_wire_safe_socket_bind_and_inode_cleanup() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let gw = MockGateway::start(GatewayState::full()).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);
    let _ = driver.hello().await.unwrap();

    // 1. Must refuse to unlink or overwrite an existing regular file (`AlreadyExists`).
    let regular = dir.path().join("do-not-delete.txt");
    std::fs::write(&regular, b"keep-me").unwrap();
    let err = steve_plugin_openlark::cli::serve_unix_until(&regular, driver.clone(), std::future::pending::<()>())
        .await
        .unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::AlreadyExists);
    assert_eq!(std::fs::read(&regular).unwrap(), b"keep-me");

    // 2. Must refuse to replace an actively listening Unix socket (`AddrInUse`).
    let active_sock = unique_socket_path(dir.path());
    let _live = UnixChannelServer::bind(&active_sock, driver.clone()).unwrap();
    let err = steve_plugin_openlark::cli::serve_unix_until(&active_sock, driver.clone(), std::future::pending::<()>())
        .await
        .unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::AddrInUse);
    let client = WireChannelDriver::connect_unix(&active_sock, WireTiming::default()).await.unwrap();
    assert_eq!(client.hello().await.unwrap().tenant.kind, TenantKind::Enterprise);
    drop(client);
    drop(_live);

    // 3. Stale socket inode is cleaned up safely, bound 0600, served, and removed on shutdown.
    let stale_sock = unique_socket_path(dir.path());
    {
        let _dead_listener = std::os::unix::net::UnixListener::bind(&stale_sock).unwrap();
    }
    assert!(stale_sock.exists(), "dropping raw UnixListener leaves a stale socket inode");

    let (sd_tx, sd_rx) = tokio::sync::oneshot::channel::<()>();
    let stale_clone = stale_sock.clone();
    let drv_clone = driver.clone();
    let task = tokio::spawn(async move {
        steve_plugin_openlark::cli::serve_unix_until(&stale_clone, drv_clone, async move {
            let _ = sd_rx.await;
        })
        .await
    });

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    let client = loop {
        match WireChannelDriver::connect_unix(&stale_sock, WireTiming::default()).await {
            Ok(c) => break c,
            Err(_) if tokio::time::Instant::now() < deadline => tokio::task::yield_now().await,
            Err(e) => panic!("failed to connect to re-bound stale unix socket: {e}"),
        }
    };
    assert_eq!(std::fs::metadata(&stale_sock).unwrap().permissions().mode() & 0o777, 0o600);
    assert_eq!(client.hello().await.unwrap().tenant.kind, TenantKind::Enterprise);
    drop(client);

    let _ = sd_tx.send(());
    task.await.unwrap().unwrap();
    assert!(!stale_sock.exists(), "socket file must be removed when serve_unix_until exits cleanly");
    let _ = stop_tx.send(true);
}

#[cfg(unix)]
#[tokio::test]
async fn real_binary_companion_endpoint_fallback_and_missing_endpoint_error() {
    let dir = tempfile::tempdir().unwrap();
    let gw = MockGateway::start(GatewayState::full()).await;
    let companion_url = format!("http://{}", gw.addr);

    // 1. Config omits `gateway_url` (provides `gateway_token`), Hub injects `STEVE_PLUGIN_COMPANION_ENDPOINT`.
    {
        let sock = unique_socket_path(dir.path());
        let data_dir = dir.path().join("data-comp-1");
        let cfg_file = dir.path().join("cfg-no-url.json");
        std::fs::write(&cfg_file, serde_json::to_string(&json!({ "gateway_token": GW_TOKEN })).unwrap()).unwrap();

        let mut child = Command::new(env!("CARGO_BIN_EXE_steve-plugin-openlark"))
            .env_clear()
            .env("STEVE_PLUGIN_SOCK", &sock)
            .env("STEVE_PLUGIN_CONFIG", &cfg_file)
            .env("STEVE_PLUGIN_DATA", &data_dir)
            .env("STEVE_PLUGIN_SUPERVISED", "1")
            .env("STEVE_PLUGIN_COMPANION_ENDPOINT", &companion_url)
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn steve-plugin-openlark with companion endpoint");

        let stderr = child.stderr.take().unwrap();
        wait_for_stderr_ready(stderr, "listening on unix://").await;

        let client = WireChannelDriver::connect_unix(&sock, WireTiming::default()).await.unwrap();
        let hello = client.hello().await.unwrap();
        assert_eq!(hello.tenant.kind, TenantKind::Enterprise);
        drop(client);

        drop(child.stdin.take());
        let status = tokio::task::spawn_blocking(move || child.wait()).await.unwrap().unwrap();
        assert!(status.success(), "companion-mode plugin did not exit cleanly on stdin EOF: {status}");
    }

    // 2. Empty `{}` config with BOTH `STEVE_PLUGIN_COMPANION_ENDPOINT` and `STEVE_PLUGIN_COMPANION_TOKEN_FILE`.
    {
        let sock = unique_socket_path(dir.path());
        let data_dir = dir.path().join("data-comp-2");
        let cfg_file = dir.path().join("cfg-empty.json");
        let tok_file = dir.path().join("companion-tok.txt");
        std::fs::write(&cfg_file, "{}").unwrap();
        std::fs::write(&tok_file, GW_TOKEN).unwrap();

        let mut child = Command::new(env!("CARGO_BIN_EXE_steve-plugin-openlark"))
            .env_clear()
            .env("STEVE_PLUGIN_SOCK", &sock)
            .env("STEVE_PLUGIN_CONFIG", &cfg_file)
            .env("STEVE_PLUGIN_DATA", &data_dir)
            .env("STEVE_PLUGIN_SUPERVISED", "1")
            .env("STEVE_PLUGIN_COMPANION_ENDPOINT", &companion_url)
            .env("STEVE_PLUGIN_COMPANION_TOKEN_FILE", &tok_file)
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn steve-plugin-openlark with companion endpoint + token file");

        let stderr = child.stderr.take().unwrap();
        wait_for_stderr_ready(stderr, "listening on unix://").await;

        let client = WireChannelDriver::connect_unix(&sock, WireTiming::default()).await.unwrap();
        let hello = client.hello().await.unwrap();
        assert_eq!(hello.tenant.kind, TenantKind::Enterprise);
        drop(client);

        drop(child.stdin.take());
        let status = tokio::task::spawn_blocking(move || child.wait()).await.unwrap().unwrap();
        assert!(status.success(), "companion-token plugin did not exit cleanly on stdin EOF: {status}");
    }

    // 3. `StartupBootstrap` omitting `gateway_url` falls back to `STEVE_PLUGIN_COMPANION_ENDPOINT`.
    {
        let sock = unique_socket_path(dir.path());
        let data_dir = dir.path().join("data-comp-boot");
        let mut child = Command::new(env!("CARGO_BIN_EXE_steve-plugin-openlark"))
            .arg("--bootstrap-stdin")
            .env_clear()
            .env("STEVE_PLUGIN_COMPANION_ENDPOINT", &companion_url)
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn steve-plugin-openlark bootstrap with companion endpoint");

        let mut secrets = BTreeMap::new();
        secrets.insert("gateway_token".to_string(), GW_TOKEN.to_string());
        let bootstrap = StartupBootstrap {
            protocol_version: CHANNEL_PROTOCOL_VERSION,
            socket_path: sock.display().to_string(),
            data_dir: data_dir.display().to_string(),
            config: BTreeMap::new(),
            secrets,
            enabled_capabilities: Vec::new(),
        };
        let mut stdin = child.stdin.take().unwrap();
        writeln!(stdin, "{}", serde_json::to_string(&bootstrap).unwrap()).unwrap();
        stdin.flush().unwrap();

        let stderr = child.stderr.take().unwrap();
        wait_for_stderr_ready(stderr, "listening on unix://").await;

        let client = WireChannelDriver::connect_unix(&sock, WireTiming::default()).await.unwrap();
        let hello = client.hello().await.unwrap();
        assert_eq!(hello.tenant.kind, TenantKind::Enterprise);
        drop(client);

        drop(stdin);
        let status = tokio::task::spawn_blocking(move || child.wait()).await.unwrap().unwrap();
        assert!(status.success(), "bootstrap companion-mode plugin did not exit cleanly on stdin EOF: {status}");
    }

    // 4. Missing BOTH `gateway_url` and `STEVE_PLUGIN_COMPANION_ENDPOINT` -> exits 2 with clear error.
    {
        let sock = unique_socket_path(dir.path());
        let data_dir = dir.path().join("data-comp-missing");
        let cfg_file = dir.path().join("cfg-missing-url.json");
        std::fs::write(&cfg_file, serde_json::to_string(&json!({ "gateway_token": GW_TOKEN })).unwrap()).unwrap();

        let output = tokio::task::spawn_blocking(move || {
            Command::new(env!("CARGO_BIN_EXE_steve-plugin-openlark"))
                .env_clear()
                .env("STEVE_PLUGIN_SOCK", &sock)
                .env("STEVE_PLUGIN_CONFIG", &cfg_file)
                .env("STEVE_PLUGIN_DATA", &data_dir)
                .env("STEVE_PLUGIN_SUPERVISED", "1")
                .stdin(Stdio::null())
                .output()
                .expect("run steve-plugin-openlark missing endpoint")
        })
        .await
        .unwrap();
        assert_eq!(output.status.code(), Some(2), "missing gateway endpoint must exit with config error code 2");
        let stderr_text = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr_text.contains("gateway_url") && stderr_text.contains("STEVE_PLUGIN_COMPANION_ENDPOINT"),
            "stderr must explain both gateway_url and STEVE_PLUGIN_COMPANION_ENDPOINT, got: {stderr_text}"
        );
    }
}
