//! `channel.v2` conformance suite tests against `OpenLarkDriver` over real Unix Domain Sockets
//! (`NDJSON` + `SMV2` binary media) and WebSocket (`/ws` + HTTP `/v2/media`) backed by a hermetic
//! mock `openlark-gateway`.

mod common;

use std::time::Duration;

use steve_channel_api::{
    CapabilityKey, ChannelDriver, ChannelErrorCode, ConfigureCapabilitiesReq, DisconnectReq, InboundEvent,
    PrincipalRef, RevokeStatus, SubscribeFrom, SubscribeReq, WritePolicy,
};
use steve_channel_conformance::{ConformanceConfig, ConformanceSuite};
use steve_channel_wire::{UnixChannelServer, WireChannelDriver, WireTiming, WsChannelServer};
use steve_plugin_openlark::driver::OpenLarkDriver;
use tokio::sync::watch;

use common::{GatewayState, HUB_TOKEN, MockGateway, PEER, SPACE_ID, unique_socket_path};

fn conformance_cfg() -> ConformanceConfig {
    let mut cfg = ConformanceConfig::new(SPACE_ID, PrincipalRef::human(PEER, "Bob"));
    cfg.event_timeout = Duration::from_secs(3);
    cfg.quiet_window = Duration::from_millis(80);
    cfg
}

#[tokio::test]
async fn certifies_full_provider_over_unix_socket_and_smv2_media() {
    let dir = tempfile::tempdir().unwrap();
    let gw = MockGateway::start(GatewayState::full()).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);

    let sock = unique_socket_path(dir.path());
    let _server = UnixChannelServer::bind(&sock, driver).unwrap();

    // Wait briefly for the driver's single gateway connection to complete hello + changes.subscribe.
    let client = WireChannelDriver::connect_unix(&sock, WireTiming::default()).await.unwrap();
    let _ = client.hello().await.unwrap();
    drop(client);

    let harness = gw.harness();
    let cfg = conformance_cfg();
    let report = ConformanceSuite::run_unix(&sock, WireTiming::default(), Some(&harness), &cfg).await.unwrap();
    eprintln!("{report}");
    report.assert_certified();

    assert!(gw.state.lock().await.revoked_self, "disconnect(revoke_upstream: true) must call cred.revoke_self");
    assert_eq!(gw.connection_count(), 1, "unified provider must open exactly ONE gateway connection");
    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn certifies_full_provider_over_ws_and_http_media() {
    let dir = tempfile::tempdir().unwrap();
    let gw = MockGateway::start(GatewayState::full()).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);

    let server = WsChannelServer::start(HUB_TOKEN, driver).await.unwrap();
    let harness = gw.harness();
    let cfg = conformance_cfg();

    let report = ConformanceSuite::run_ws(
        server.ws_url().as_str(),
        server.token(),
        None,
        WireTiming::default(),
        Some(&harness),
        &cfg,
    )
    .await
    .unwrap();
    eprintln!("{report}");
    report.assert_certified();
    assert_eq!(gw.connection_count(), 1, "unified provider must open exactly ONE gateway connection");
    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn minimal_gateway_capabilities_stay_honest_and_report_manual_revoke_command() {
    let dir = tempfile::tempdir().unwrap();
    let gw = MockGateway::start(GatewayState::minimal()).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);

    let sock = unique_socket_path(dir.path());
    let _server = UnixChannelServer::bind(&sock, driver.clone()).unwrap();

    let hello = driver.hello().await.unwrap();
    assert_eq!(hello.write_policy, WritePolicy::Restricted);
    assert!(!hello.capabilities.threads.is_usable());
    assert!(!hello.capabilities.interactivity.is_usable());
    assert!(!hello.capabilities.read_state.is_usable());
    assert!(!hello.capabilities.audience.spec().unwrap().can_list_spaces);
    assert!(!hello.capabilities.audience.spec().unwrap().can_list_members);
    assert!(!hello.capabilities.editing.spec().unwrap().can_edit_text);
    assert!(hello.capabilities.editing.spec().unwrap().receives_inbound_edits);

    // Without `cred.v1`, disconnect(revoke_upstream: true) returns Unsupported + actionable CLI command.
    let dis = driver.disconnect(DisconnectReq { revoke_upstream: true }).await.unwrap();
    assert_eq!(dis.revoke_status, RevokeStatus::Unsupported);
    assert!(dis.reason_code.is_some());
    assert!(dis.manual_command.as_deref().is_some_and(|cmd| cmd.contains("openlark-gateway cred revoke")));

    // Run full conformance suite with harness against minimal gateway: every unavailable domain
    // skips honestly by CapabilityUnavailable (0 failures, 0 HarnessNotProvided skips!).
    let harness = gw.harness();
    let cfg = conformance_cfg();
    let report = ConformanceSuite::run_unix(&sock, WireTiming::default(), Some(&harness), &cfg).await.unwrap();
    eprintln!("{report}");
    report.assert_certified();
    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn read_only_credential_enforces_write_policy_forbidden() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = GatewayState::minimal();
    state.scopes = vec!["chats.read".into(), "messages.read".into()];
    state.write_mode = None;
    let gw = MockGateway::start(state).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);

    let sock = unique_socket_path(dir.path());
    let _server = UnixChannelServer::bind(&sock, driver.clone()).unwrap();

    let hello = driver.hello().await.unwrap();
    assert_eq!(hello.write_policy, WritePolicy::Forbidden);

    let harness = gw.harness();
    let cfg = conformance_cfg();
    let report = ConformanceSuite::run_unix(&sock, WireTiming::default(), Some(&harness), &cfg).await.unwrap();
    eprintln!("{report}");
    report.assert_certified();
    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn configure_capabilities_disables_domain_and_emits_capabilities_changed() {
    let dir = tempfile::tempdir().unwrap();
    let gw = MockGateway::start(GatewayState::full()).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);

    let sock = unique_socket_path(dir.path());
    let _server = UnixChannelServer::bind(&sock, driver).unwrap();
    let client = WireChannelDriver::connect_unix(&sock, WireTiming::default()).await.unwrap();

    let (_sub, mut rx) = client.subscribe(SubscribeReq { from: SubscribeFrom::Now }).await.unwrap();
    let updated = client
        .configure_capabilities(ConfigureCapabilitiesReq {
            enabled_capabilities: vec![CapabilityKey::History, CapabilityKey::Audience],
        })
        .await
        .unwrap();
    assert!(updated.history.is_usable());
    assert!(updated.audience.is_usable());
    assert!(!updated.reactions.is_usable());
    assert!(!updated.threads.is_usable());

    let batch = tokio::time::timeout(Duration::from_secs(2), rx.recv()).await.unwrap().unwrap();
    assert!(
        batch
            .events
            .iter()
            .any(|ev| matches!(&ev.payload, InboundEvent::CapabilitiesChanged(c) if !c.reactions.is_usable())),
        "CapabilitiesChanged event must arrive on live stream"
    );

    // Calling a now-disabled capability rejects honestly with CapabilityUnsupported.
    let err = client
        .list_thread_messages(steve_channel_api::ThreadHistoryReq {
            space_id: SPACE_ID.into(),
            thread_id: "th_1".into(),
            limit: 10,
            order: steve_channel_api::HistoryOrder::Asc,
            page_token: None,
        })
        .await
        .unwrap_err();
    assert_eq!(err.code, ChannelErrorCode::CapabilityUnsupported);

    let _ = stop_tx.send(true);
}
