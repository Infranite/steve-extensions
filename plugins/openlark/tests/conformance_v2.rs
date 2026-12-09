//! `channel.v2` conformance suite tests against `OpenLarkDriver` over real Unix Domain Sockets
//! (`NDJSON` + `SMV2` binary media) and WebSocket (`/ws` + HTTP `/v2/media`) backed by a hermetic
//! mock `openlark-gateway`.

mod common;

use std::time::Duration;

use serde_json::json;
use steve_channel_api::{
    AckBatchReq, CapabilityGapReason, CapabilityKey, ChannelDriver, ChannelErrorCode, ConfigureCapabilitiesReq,
    DisconnectReq, InboundEvent, NameResolutionSource, PrincipalRef, RevokeStatus, SubscribeFrom, SubscribeReq,
    TenantKind, TimestampMs, WritePolicy,
};
use steve_channel_conformance::{CaseVerdict, ConformanceConfig, ConformanceSuite, SkipReason, SuiteGroup};
use steve_channel_wire::{UnixChannelServer, WireChannelDriver, WireTiming, WsChannelServer};
use steve_plugin_openlark::driver::OpenLarkDriver;
use steve_plugin_openlark::name_book::NAME_BOOK_FILE;
use steve_plugin_openlark::store;
use tokio::sync::watch;

use common::{GatewayState, HUB_TOKEN, MockGateway, PEER, SPACE_ID, SPACE_OC_ID, TENANT_NAME, unique_socket_path};

fn conformance_cfg() -> ConformanceConfig {
    let mut cfg = ConformanceConfig::new(SPACE_OC_ID, PrincipalRef::human(PEER, "Bob"));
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

    // Wait for the driver's single gateway connection to complete hello + changes.subscribe.
    let client = WireChannelDriver::connect_unix(&sock, WireTiming::default()).await.unwrap();
    let hello = client.hello().await.unwrap();
    assert_eq!(hello.tenant.kind, TenantKind::Enterprise);
    assert_eq!(hello.tenant.name.as_deref(), Some(TENANT_NAME));
    assert!(hello.capabilities.directory.is_usable());
    assert_eq!(gw.connection_count(), 1, "unified provider must open exactly ONE gateway connection at startup");
    drop(client);

    let harness = gw.harness();
    let cfg = conformance_cfg();
    let report = ConformanceSuite::run_unix(&sock, WireTiming::default(), Some(&harness), &cfg).await.unwrap();
    eprintln!("{report}");
    report.assert_certified();
    assert!(
        report.cases_in(SuiteGroup::TDirectory).iter().all(|c| c.verdict == CaseVerdict::Passed),
        "enterprise openlark must pass all T-Directory cases"
    );

    assert!(gw.state.lock().await.revoked_self, "disconnect(revoke_upstream: true) must call cred.revoke_self");
    assert_eq!(gw.max_concurrent_connections(), 1, "unified provider must keep at most ONE concurrent gateway socket");
    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn certifies_full_provider_over_ws_and_http_media() {
    let dir = tempfile::tempdir().unwrap();
    let gw = MockGateway::start(GatewayState::full()).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);

    let _ = driver.hello().await.unwrap();
    assert_eq!(gw.connection_count(), 1, "unified provider must open exactly ONE gateway connection at startup");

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
    assert_eq!(gw.max_concurrent_connections(), 1, "unified provider must keep at most ONE concurrent gateway socket");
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
    assert!(hello.capabilities.audience.spec().unwrap().can_list_spaces);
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

#[tokio::test]
async fn certifies_personal_account_without_org_metadata_or_directory() {
    let dir = tempfile::tempdir().unwrap();
    let gw = MockGateway::start(GatewayState::personal()).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);

    let sock = unique_socket_path(dir.path());
    let _server = UnixChannelServer::bind(&sock, driver.clone()).unwrap();

    let hello = driver.hello().await.unwrap();
    assert_eq!(hello.tenant.kind, TenantKind::Unknown);
    assert!(hello.tenant.name.is_none());
    assert!(hello.tenant.tenant_key.is_none());
    assert!(hello.tenant.verified_domains.is_empty());
    assert!(hello.self_org_profile.is_none());
    assert!(!hello.capabilities.directory.is_usable());

    let harness = gw.harness();
    let cfg = conformance_cfg();
    let report = ConformanceSuite::run_unix(&sock, WireTiming::default(), Some(&harness), &cfg).await.unwrap();
    eprintln!("{report}");
    report.assert_certified();
    assert!(
        report
            .cases_in(SuiteGroup::TDirectory)
            .iter()
            .any(|c| { c.name == "tenant_classification_and_account_key" && c.verdict == CaseVerdict::Passed })
    );
    assert!(report.cases_in(SuiteGroup::TDirectory).iter().any(|c| matches!(
        c.verdict,
        CaseVerdict::Skipped { reason: SkipReason::CapabilityUnavailable(CapabilityGapReason::PlatformUnsupported) }
    )));
    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn four_tier_sender_name_fallback_resolves_across_tiers_and_persists_name_book() {
    let dir = tempfile::tempdir().unwrap();
    // Disable org directory (`org.v1` / `people.read`) to exercise Tiers 2, 3, 4a, 4b, and Unresolved.
    let mut state = GatewayState::full();
    state.features.retain(|f| f != "org.v1");
    state.scopes.retain(|s| s != "people.read" && s != "org.read");
    state.members.get_mut(SPACE_ID).unwrap().push(json!({
        "id": "u_member_only",
        "name": "Member From Scan",
        "kind": "user",
        "role": "member"
    }));
    let now = TimestampMs::now_utc().as_i64();
    state.messages.insert(
        "om_hist_mention".to_string(),
        json!({
            "id": "om_hist_mention",
            "chat": SPACE_ID,
            "sender": { "id": PEER, "name": "Bob", "kind": "user" },
            "created_ms": now - 5_000,
            "content": { "type": "text", "text": "ping @Mentioned Colleague" },
            "mentions": [{ "user": "u_mention_only", "name": "Mentioned Colleague" }]
        }),
    );

    let gw = MockGateway::start(state).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);
    let _ = driver.hello().await.unwrap();

    let (_sub, mut rx) = driver.subscribe(SubscribeReq { from: SubscribeFrom::Now }).await.unwrap();

    let push_unnamed = |id: &str, sender_id: &str, sender_name: Option<&str>| {
        let gw_ref = gw.clone();
        let id = id.to_string();
        let sender_id = sender_id.to_string();
        let sender_name = sender_name.map(str::to_string);
        async move {
            let mut st = gw_ref.state.lock().await;
            let ts = TimestampMs::now_utc().as_i64();
            let sender = match sender_name {
                Some(n) => json!({ "id": sender_id, "name": n, "kind": "user" }),
                None => json!({ "id": sender_id, "kind": "user" }),
            };
            st.broadcast_change(json!({
                "kind": "message",
                "op": "upsert",
                "chat": SPACE_ID,
                "mine": false,
                "at_ms": ts,
                "message": {
                    "id": id,
                    "chat": SPACE_ID,
                    "sender": sender,
                    "created_ms": ts,
                    "content": { "type": "text", "text": "hello" }
                }
            }));
        }
    };

    async fn next_message(
        driver: &OpenLarkDriver,
        rx: &mut tokio::sync::mpsc::Receiver<steve_channel_api::InboundBatch>,
        expected_source_id: &str,
    ) -> steve_channel_api::MessageCreatedEvent {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            let batch = tokio::time::timeout(rem, rx.recv()).await.expect("timed out waiting for message").unwrap();
            let ack_req = AckBatchReq { subscription: batch.subscription, seq: batch.seq };
            let mut found = None;
            for env in batch.events {
                if found.is_none()
                    && let InboundEvent::MessageCreated(m) = env.payload
                    && m.locator.source_id.as_ref().map(|s| s.as_str()) == Some(expected_source_id)
                {
                    found = Some(m);
                }
            }
            let _ = driver.ack(ack_req).await;
            if let Some(m) = found {
                return m;
            }
        }
    }

    // Helper: poll `name-book.json` until a background lookup records the expected user name.
    let wait_for_name_book = |uid: &str, expected: &str| {
        let path = dir.path().join(NAME_BOOK_FILE);
        let uid = uid.to_string();
        let expected = expected.to_string();
        async move {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
            loop {
                if let Some(disk) = store::read_json::<serde_json::Value>(&path)
                    && disk.pointer(&format!("/entries/{uid}/name")).and_then(|v| v.as_str()) == Some(expected.as_str())
                {
                    return;
                }
                assert!(tokio::time::Instant::now() < deadline, "timed out waiting for {uid} in name-book.json");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    };

    // Tier 2: inline name populates persistent `name-book.json`.
    push_unnamed("om_t2", "u_cached_user", Some("Cached Carol")).await;
    let m1 = next_message(&driver, &mut rx, "om_t2").await;
    assert_eq!(m1.sender.display_name.as_deref(), Some("Cached Carol"));
    assert_eq!(m1.sender.name_source, Some(NameResolutionSource::MessageInline));

    // Tier 4a: realtime path never waits on `chats.members`; first event emits `Unresolved` promptly
    // while background scan populates `name-book.json` for subsequent messages.
    push_unnamed("om_t4a", "u_member_only", None).await;
    let m2 = next_message(&driver, &mut rx, "om_t4a").await;
    assert_eq!(m2.sender.display_name, None);
    assert_eq!(m2.sender.name_source, Some(NameResolutionSource::Unresolved));
    wait_for_name_book("u_member_only", "Member From Scan").await;
    push_unnamed("om_t4a_2", "u_member_only", None).await;
    let m2_cached = next_message(&driver, &mut rx, "om_t4a_2").await;
    assert_eq!(m2_cached.sender.display_name.as_deref(), Some("Member From Scan"));
    assert_eq!(m2_cached.sender.name_source, Some(NameResolutionSource::CachedRoster));

    // Tier 4b: realtime path never waits on `messages.history`; first event emits `Unresolved`
    // while background scan populates `name-book.json` for subsequent messages.
    push_unnamed("om_t4b", "u_mention_only", None).await;
    let m3 = next_message(&driver, &mut rx, "om_t4b").await;
    assert_eq!(m3.sender.display_name, None);
    assert_eq!(m3.sender.name_source, Some(NameResolutionSource::Unresolved));
    wait_for_name_book("u_mention_only", "Mentioned Colleague").await;
    push_unnamed("om_t4b_2", "u_mention_only", None).await;
    let m3_cached = next_message(&driver, &mut rx, "om_t4b_2").await;
    assert_eq!(m3_cached.sender.display_name.as_deref(), Some("Mentioned Colleague"));
    assert_eq!(m3_cached.sender.name_source, Some(NameResolutionSource::CachedRoster));

    // All tiers miss -> Unresolved + negative cache prevents re-running scans on repeated messages.
    push_unnamed("om_unres", "u_ghost_999", None).await;
    let m4 = next_message(&driver, &mut rx, "om_unres").await;
    assert_eq!(m4.sender.display_name, None);
    assert_eq!(m4.sender.name_source, Some(NameResolutionSource::Unresolved));
    let bg_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let hist_calls = gw.state.lock().await.rpc_calls.iter().filter(|(m, _)| m == "messages.history").count();
        if hist_calls >= 2 {
            break;
        }
        assert!(tokio::time::Instant::now() < bg_deadline, "background history scan did not finish in time");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tokio::time::sleep(Duration::from_millis(30)).await;
    let (mem_before, hist_before) = {
        let st = gw.state.lock().await;
        (
            st.rpc_calls.iter().filter(|(m, _)| m == "chats.members").count(),
            st.rpc_calls.iter().filter(|(m, _)| m == "messages.history").count(),
        )
    };
    push_unnamed("om_unres_2", "u_ghost_999", None).await;
    let m4_repeat = next_message(&driver, &mut rx, "om_unres_2").await;
    assert_eq!(m4_repeat.sender.display_name, None);
    assert_eq!(m4_repeat.sender.name_source, Some(NameResolutionSource::Unresolved));
    tokio::time::sleep(Duration::from_millis(30)).await;
    let (mem_after, hist_after) = {
        let st = gw.state.lock().await;
        (
            st.rpc_calls.iter().filter(|(m, _)| m == "chats.members").count(),
            st.rpc_calls.iter().filter(|(m, _)| m == "messages.history").count(),
        )
    };
    assert_eq!(mem_after, mem_before, "negative cache must prevent repeated chats.members scans");
    assert_eq!(hist_after, hist_before, "negative cache must prevent repeated messages.history scans");

    // Restart driver against the SAME data_dir: Tier 3 `name-book.json` resolves `u_cached_user`
    // even when a new message omits inline sender name!
    let prev_sub = gw.current_subscribe_gen();
    let _ = stop_tx.send(true);
    let (stop_tx2, stop_rx2) = watch::channel(false);
    let driver2 = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx2);
    // Deterministically await live gateway hello + changes.subscribe before pushing the next event.
    gw.wait_for_subscribe_gen(prev_sub).await;
    let _ = driver2.hello().await.unwrap();
    let (_sub2, mut rx2) = driver2.subscribe(SubscribeReq { from: SubscribeFrom::Now }).await.unwrap();
    push_unnamed("om_t3", "u_cached_user", None).await;
    let m5 = next_message(&driver2, &mut rx2, "om_t3").await;
    assert_eq!(m5.sender.display_name.as_deref(), Some("Cached Carol"));
    assert_eq!(m5.sender.name_source, Some(NameResolutionSource::CachedRoster));
    let _ = stop_tx2.send(true);
}

#[tokio::test]
async fn same_account_reinstall_keeps_identical_account_identity_quadruple() {
    let dir1 = tempfile::tempdir().unwrap();
    let dir2 = tempfile::tempdir().unwrap();
    let gw = MockGateway::start(GatewayState::full()).await;

    let (stop_tx1, stop_rx1) = watch::channel(false);
    let d1 = OpenLarkDriver::start(gw.settings(dir1.path()), stop_rx1);
    let h1 = d1.hello().await.unwrap();
    let _ = stop_tx1.send(true);

    // Brand-new empty data_dir simulating credential recreation / plugin reinstall.
    let (stop_tx2, stop_rx2) = watch::channel(false);
    let d2 = OpenLarkDriver::start(gw.settings(dir2.path()), stop_rx2);
    let h2 = d2.hello().await.unwrap();
    let _ = stop_tx2.send(true);

    assert_eq!(
        h1.account_identity_key(),
        h2.account_identity_key(),
        "reinstalled/recreated plugin for the same account MUST report identical identity quadruple"
    );
    assert_eq!(h1.tenant.kind, h2.tenant.kind);
    assert_eq!(h1.tenant.tenant_key, h2.tenant.tenant_key);
}

#[tokio::test]
async fn delegated_user_reports_unsupported_capabilities_maps_230011_and_dedups_redeliveries() {
    use steve_channel_api::{
        AccountMode, ExpandForwardReq, ForwardExpandRef, IdempotencyKey, InteractionAck, InteractionId, MessageContent,
        MessageLocator, OpenDirectSpaceReq, OpenTurnReq, OutboundTarget, PrincipalId, SendMessageReq, ThreadTarget,
        TurnId,
    };

    let dir = tempfile::tempdir().unwrap();
    let gw = MockGateway::start(GatewayState::full()).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);

    let hello = driver.hello().await.unwrap();
    assert_eq!(hello.account_mode, AccountMode::DelegatedUser);
    assert_eq!(hello.capabilities.live_turn.gap_reason(), Some(&CapabilityGapReason::ModeUnsupported));
    assert_eq!(hello.capabilities.interactivity.gap_reason(), Some(&CapabilityGapReason::ModeUnsupported));
    assert!(!hello.capabilities.history.spec().unwrap().supports_forward_expand);
    assert!(!hello.capabilities.cards.spec().unwrap().can_send_outbound);
    assert!(!hello.capabilities.audience.spec().unwrap().receives_membership_events);

    // Unsupported gateway RPCs fail honestly without making phantom gateway calls.
    let err_dm = driver
        .open_direct_space(OpenDirectSpaceReq {
            expected_sender: hello.self_principal.id.clone(),
            expected_mode: AccountMode::DelegatedUser,
            peer: PrincipalId::from(PEER),
        })
        .await
        .unwrap_err();
    assert_eq!(err_dm.code, ChannelErrorCode::CapabilityUnsupported);

    let err_fwd = driver
        .expand_forward(ExpandForwardReq {
            locator: MessageLocator::from_source(SPACE_ID, "om_fwd_1"),
            expand_ref: ForwardExpandRef::from("fwd_1"),
        })
        .await
        .unwrap_err();
    assert_eq!(err_fwd.code, ChannelErrorCode::CapabilityUnsupported);

    let err_ack =
        driver.ack_interaction(&InteractionId::from("int_1"), InteractionAck::AcceptedSilent).await.unwrap_err();
    assert_eq!(err_ack.code, ChannelErrorCode::CapabilityUnsupported);

    let err_turn = driver
        .open_turn(OpenTurnReq {
            turn_id: TurnId::new("turn_unsupported_1"),
            idempotency_key: IdempotencyKey::new("idem-turn-unsupported"),
            expected_sender: hello.self_principal.id.clone(),
            expected_mode: AccountMode::DelegatedUser,
            target: OutboundTarget::main_timeline(SPACE_ID),
            requester: PrincipalRef::human(PEER, "Bob"),
            can_stop: true,
            locale: None,
        })
        .await
        .unwrap_err();
    assert_eq!(err_turn.code, ChannelErrorCode::CapabilityUnsupported);

    // Real openlark-gateway envelope: `code: "upstream"` with `data.lark_code: 230011` (withdrawn root)
    // maps cleanly to `ChannelErrorCode::MessageNotFound`.
    gw.state.lock().await.send_faults.push_back(common::GatewayFault {
        code: "upstream".to_string(),
        lark_code: Some(230_011),
        ..common::GatewayFault::default()
    });
    let err = driver
        .send_message(SendMessageReq {
            idempotency_key: IdempotencyKey::new("idem-230011"),
            expected_sender: hello.self_principal.id.clone(),
            expected_mode: AccountMode::DelegatedUser,
            target: OutboundTarget {
                space_id: SPACE_ID.into(),
                thread: ThreadTarget::StartFromMessage {
                    locator: MessageLocator::from_source(SPACE_ID, "om_withdrawn_root"),
                },
                reply_to: Some(MessageLocator::from_source(SPACE_ID, "om_withdrawn_root")),
                broadcast_to_space: false,
            },
            content: MessageContent::plain("progress update"),
            silent: false,
            suppress_link_previews: false,
        })
        .await
        .unwrap_err();
    assert_eq!(err.code, ChannelErrorCode::MessageNotFound);

    // Inbound WebSocket redelivery of the exact same (chat, msg_id) is suppressed by 1024-entry dedup.
    let (_sub, mut rx) = driver.subscribe(SubscribeReq { from: SubscribeFrom::Now }).await.unwrap();
    let dup_msg = json!({
        "id": "om_redeliver_1",
        "chat": SPACE_ID,
        "sender": { "id": PEER, "name": "Bob", "kind": "user" },
        "created_ms": TimestampMs::now_utc().as_i64(),
        "content": { "type": "text", "text": "hello once" },
    });
    {
        let mut st = gw.state.lock().await;
        for _ in 0..2 {
            st.broadcast_change(json!({
                "kind": "message",
                "op": "upsert",
                "chat": SPACE_ID,
                "at_ms": TimestampMs::now_utc().as_i64(),
                "message": dup_msg,
            }));
        }
    }
    let first = tokio::time::timeout(Duration::from_secs(2), rx.recv()).await.unwrap().unwrap();
    assert_eq!(first.events.len(), 1);
    let second = tokio::time::timeout(Duration::from_millis(120), rx.recv()).await;
    assert!(second.is_err(), "duplicate WebSocket message redelivery MUST be suppressed");

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn im_avatars_v1_passthrough_and_proxy_download_respects_avatar_scopes() {
    use steve_channel_api::{AssetId, MediaDownloadReq, MessageLocator, RemoteSpaceId};

    let dir = tempfile::tempdir().unwrap();
    let mut state = GatewayState::minimal();
    state.features = vec!["im.v1".into(), "im_avatars.v1".into(), "media.v1".into()];
    // Only `chats.read` — NO `messages.read`!
    state.scopes = vec!["chats.read".into()];
    state.chats.insert(
        SPACE_ID.to_string(),
        json!({
            "id": SPACE_ID,
            "kind": "group",
            "name": "Engineering",
            "avatar_key": "v2_eng_key",
            "avatar_ref": "a.c.chat_eng_1.djJfZW5nX2tleQ",
        }),
    );
    let png = b"\x89PNG\r\n\x1a\nfake-group-avatar".to_vec();
    state.media.insert(
        "a.c.chat_eng_1.djJfZW5nX2tleQ".into(),
        common::StoredMedia { bytes: png.clone(), mime: "image/png".into() },
    );
    state.media.insert(
        "a.u.u_peer_200.djJfdXNlcg".into(),
        common::StoredMedia { bytes: png.clone(), mime: "image/png".into() },
    );
    state.media.insert(
        "m.chat_eng_1.msg_1.img_1".into(),
        common::StoredMedia { bytes: png.clone(), mime: "image/png".into() },
    );
    state.media.insert(
        "a.c.chat_eng_1.c3ZnX3hzcw".into(),
        common::StoredMedia {
            bytes: b"<svg xmlns='http://www.w3.org/2000/svg'><script>alert(1)</script></svg>".to_vec(),
            mime: "image/svg+xml".into(),
        },
    );

    let gw = MockGateway::start(state).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);
    let _hello = driver.hello().await.unwrap();

    let meta = driver.get_space(&RemoteSpaceId::from(SPACE_ID)).await.unwrap();
    assert!(meta.avatar_url.is_none());
    assert_eq!(meta.avatar_asset_id.as_ref().map(AssetId::as_str), Some("a.c.chat_eng_1.djJfZW5nX2tleQ"));

    // Chat avatar ref (`a.c.*`) downloads with `chats.read` alone (no `messages.read`).
    let chat_av = driver
        .download_media(MediaDownloadReq {
            locator: MessageLocator { space_id: RemoteSpaceId::from(SPACE_ID), source_id: None, platform_id: None },
            asset_id: AssetId::from("a.c.chat_eng_1.djJfZW5nX2tleQ"),
            max_bytes: 2 * 1024 * 1024,
        })
        .await
        .unwrap();
    assert_eq!(chat_av.bytes, png);
    assert_eq!(chat_av.mime, "image/png");

    // User avatar ref (`a.u.*`) also downloads with `chats.read`.
    let user_av = driver
        .download_media(MediaDownloadReq {
            locator: MessageLocator { space_id: RemoteSpaceId::from(SPACE_ID), source_id: None, platform_id: None },
            asset_id: AssetId::from("a.u.u_peer_200.djJfdXNlcg"),
            max_bytes: 2 * 1024 * 1024,
        })
        .await
        .unwrap();
    assert_eq!(user_av.bytes, png);

    // Regular message media (`m.*`) MUST remain blocked when `messages.read` is absent.
    let msg_err = driver
        .download_media(MediaDownloadReq {
            locator: MessageLocator::from_source(SPACE_ID, "msg_1"),
            asset_id: AssetId::from("m.chat_eng_1.msg_1.img_1"),
            max_bytes: 2 * 1024 * 1024,
        })
        .await
        .unwrap_err();
    assert_eq!(msg_err.code, ChannelErrorCode::CapabilityUnsupported);

    // Non-raster SVG/HTML avatar payloads MUST fail closed (`AttachmentInvalid`).
    let svg_err = driver
        .download_media(MediaDownloadReq {
            locator: MessageLocator { space_id: RemoteSpaceId::from(SPACE_ID), source_id: None, platform_id: None },
            asset_id: AssetId::from("a.c.chat_eng_1.c3ZnX3hzcw"),
            max_bytes: 2 * 1024 * 1024,
        })
        .await
        .unwrap_err();
    assert_eq!(svg_err.code, ChannelErrorCode::AttachmentInvalid);

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn directory_disabled_suppresses_self_org_profile_and_empty_allowlist_disables_all() {
    let dir = tempfile::tempdir().unwrap();
    let gw = MockGateway::start(GatewayState::full()).await;
    let mut settings = gw.settings(dir.path());
    // Hub omits `CapabilityKey::Directory` when `directory.read` is disabled.
    settings.enabled_capabilities = Some(vec![CapabilityKey::History, CapabilityKey::Audience]);
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(settings, stop_rx);

    let sock = unique_socket_path(dir.path());
    let _server = UnixChannelServer::bind(&sock, driver.clone()).unwrap();
    let client = WireChannelDriver::connect_unix(&sock, WireTiming::default()).await.unwrap();

    let hello = client.hello().await.unwrap();
    assert_eq!(hello.tenant.kind, TenantKind::Enterprise);
    assert!(!hello.capabilities.directory.is_usable());
    assert_eq!(hello.capabilities.directory.gap_reason(), Some(&CapabilityGapReason::DisabledByRemotePolicy));
    assert!(hello.self_org_profile.is_none(), "hello() must not fetch self_org_profile when directory.read is off");

    let calls = gw.state.lock().await.rpc_calls.clone();
    assert!(
        !calls.iter().any(|(m, _)| m == "people.get" || m == "people.batch"),
        "no gateway directory RPCs may fire while CapabilityKey::Directory is disabled; saw {calls:?}"
    );

    let dir_err = client.directory_self_context().await.unwrap_err();
    assert_eq!(dir_err.code, ChannelErrorCode::CapabilityUnsupported);

    // Explicit empty allowlist in `capabilities.configure` MUST disable all capability domains
    // (must never reset to allow-all).
    let empty_caps =
        client.configure_capabilities(ConfigureCapabilitiesReq { enabled_capabilities: Vec::new() }).await.unwrap();
    assert!(!empty_caps.history.is_usable());
    assert!(!empty_caps.audience.is_usable());
    assert!(!empty_caps.attachments.is_usable());
    assert!(!empty_caps.directory.is_usable());
    assert!(!empty_caps.threads.is_usable());
    assert_eq!(empty_caps.history.gap_reason(), Some(&CapabilityGapReason::DisabledByRemotePolicy));

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn write_guard_rejects_locked_and_expired_sessions_before_calling_gateway() {
    use steve_channel_api::{AccountMode, AuthState, IdempotencyKey, MessageContent, OutboundTarget, SendMessageReq};
    use steve_channel_conformance::ConformanceHarness;

    let dir = tempfile::tempdir().unwrap();
    let gw = MockGateway::start(GatewayState::full()).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);

    let hello = driver.hello().await.unwrap();
    let self_id = hello.self_principal.id.clone();
    let (_sub, mut rx) = driver.subscribe(SubscribeReq { from: SubscribeFrom::Now }).await.unwrap();
    let harness = gw.harness();

    async fn wait_for_auth(rx: &mut tokio::sync::mpsc::Receiver<steve_channel_api::InboundBatch>, target: AuthState) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            let batch = tokio::time::timeout(rem, rx.recv())
                .await
                .expect("timed out waiting for AuthStateChanged")
                .expect("stream closed before AuthStateChanged");
            if batch
                .events
                .iter()
                .any(|ev| matches!(&ev.payload, InboundEvent::AuthStateChanged(state) if state.auth_state == target))
            {
                return;
            }
        }
    }

    // 1. Locked session -> fail closed with SessionLocked before any messages.send RPC.
    assert!(harness.set_auth_and_write_policy(AuthState::Locked, WritePolicy::Allowed, Some("locked".into())).await);
    wait_for_auth(&mut rx, AuthState::Locked).await;
    let before_locked = gw.state.lock().await.rpc_calls.iter().filter(|(m, _)| m == "messages.send").count();
    let err = driver
        .send_message(SendMessageReq {
            idempotency_key: IdempotencyKey::new("idem-locked-guard"),
            expected_sender: self_id.clone(),
            expected_mode: AccountMode::DelegatedUser,
            target: OutboundTarget::main_timeline(SPACE_ID),
            content: MessageContent::plain("must not send while locked"),
            silent: false,
            suppress_link_previews: false,
        })
        .await
        .unwrap_err();
    assert_eq!(err.code, ChannelErrorCode::SessionLocked);
    let after_locked = gw.state.lock().await.rpc_calls.iter().filter(|(m, _)| m == "messages.send").count();
    assert_eq!(before_locked, after_locked, "locked write guard must fail before calling gateway");

    // 2. Expired session -> fail closed with AuthExpired before any messages.send RPC.
    assert!(
        harness.set_auth_and_write_policy(AuthState::AuthRequired, WritePolicy::Allowed, Some("expired".into())).await
    );
    wait_for_auth(&mut rx, AuthState::AuthRequired).await;
    let err = driver
        .send_message(SendMessageReq {
            idempotency_key: IdempotencyKey::new("idem-expired-guard"),
            expected_sender: self_id,
            expected_mode: AccountMode::DelegatedUser,
            target: OutboundTarget::main_timeline(SPACE_ID),
            content: MessageContent::plain("must not send while expired"),
            silent: false,
            suppress_link_previews: false,
        })
        .await
        .unwrap_err();
    assert_eq!(err.code, ChannelErrorCode::AuthExpired);
    let after_expired = gw.state.lock().await.rpc_calls.iter().filter(|(m, _)| m == "messages.send").count();
    assert_eq!(before_locked, after_expired, "expired write guard must fail before calling gateway");

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn ws_media_proxy_handles_contact_party_avatar_zero_max_bytes_and_utf8_upload() {
    use steve_channel_api::{
        AccountMode, AssetId, MediaDownloadReq, MediaKind, MediaUploadReq, MessageLocator, RemoteSpaceId,
    };

    let dir = tempfile::tempdir().unwrap();
    let mut state = GatewayState::full();
    let png = b"\x89PNG\r\n\x1a\ncontact-party-avatar".to_vec();
    state.media.insert(
        "a.u.u_peer_200.djJfY29udGFjdA".into(),
        common::StoredMedia { bytes: png.clone(), mime: "image/png".into() },
    );

    let gw = MockGateway::start(state).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);
    let hello = driver.hello().await.unwrap();

    let server = WsChannelServer::start(HUB_TOKEN, driver).await.unwrap();
    let client = WireChannelDriver::connect_ws(server.ws_url().as_str(), server.token(), None, WireTiming::default())
        .await
        .unwrap();

    // 1. Contact party avatar proxy shape (`space_id == ""` + `a.u.*`), matching Hub `/api/parties/{id}/avatar`.
    let party_av = client
        .download_media(MediaDownloadReq {
            locator: MessageLocator { space_id: RemoteSpaceId::new(""), source_id: None, platform_id: None },
            asset_id: AssetId::new("a.u.u_peer_200.djJfY29udGFjdA"),
            max_bytes: 2 * 1024 * 1024,
        })
        .await
        .unwrap();
    assert_eq!(party_av.bytes, png);
    assert_eq!(party_av.mime, "image/png");

    // 2. `max_bytes == 0` fails closed with `InvalidRequest`.
    let zero_err = client
        .download_media(MediaDownloadReq {
            locator: MessageLocator { space_id: RemoteSpaceId::new(""), source_id: None, platform_id: None },
            asset_id: AssetId::new("a.u.u_peer_200.djJfY29udGFjdA"),
            max_bytes: 0,
        })
        .await
        .unwrap_err();
    assert_eq!(zero_err.code, ChannelErrorCode::InvalidRequest);

    // 3. Non-ASCII UTF-8 filename upload round-trips through `WsChannelServer` RFC 5987 header encoding.
    let uploaded = client
        .upload_media(MediaUploadReq {
            expected_sender: hello.self_principal.id,
            expected_mode: AccountMode::DelegatedUser,
            kind: MediaKind::File,
            name: Some("会议纪要 — Q4.txt".to_string()),
            mime: "text/plain".to_string(),
            bytes: b"hello utf8 filename".to_vec(),
        })
        .await
        .unwrap();
    assert!(!uploaded.asset_id.as_str().is_empty());

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn send_message_before_gateway_hello_and_after_disconnect_returns_upstream_unavailable() {
    use steve_channel_api::{
        AccountMode, AuthState, IdempotencyKey, MessageContent, OutboundTarget, PrincipalId, RetryDirective,
        SendMessageReq,
    };
    use steve_plugin_openlark::config::{Settings, Timing};
    use tokio::net::TcpListener;
    use zeroize::Zeroizing;

    // 1. Silent listener accepts TCP without completing WebSocket handshake or gateway `hello`,
    //    putting the driver first in `LinkStatus::Connecting` and then `LinkStatus::Down`.
    let silent = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let silent_addr = silent.local_addr().unwrap();
    let accept_task = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((stream, _)) = silent.accept().await {
            held.push(stream);
        }
    });

    let dir_pre = tempfile::tempdir().unwrap();
    let settings_pre = Settings {
        gateway: steve_plugin_openlark::config::endpoints(&format!("ws://{silent_addr}")).unwrap(),
        gateway_token: Zeroizing::new(common::GW_TOKEN.to_string()),
        data: dir_pre.path().to_path_buf(),
        timing: Timing {
            health_tick: Duration::from_secs(60),
            call_timeout: Duration::from_millis(120),
            reconnect_min: Duration::from_millis(50),
            reconnect_max: Duration::from_millis(100),
            hello_wait: Duration::from_millis(100),
            ..Timing::default()
        },
        enabled_capabilities: None,
    };
    let (stop_pre_tx, stop_pre_rx) = watch::channel(false);
    let pre_driver = OpenLarkDriver::start(settings_pre, stop_pre_rx);

    let health_connecting = pre_driver.health().await.unwrap();
    assert_eq!(health_connecting.auth_state, AuthState::Degraded);
    assert_ne!(
        health_connecting.write_policy,
        WritePolicy::Forbidden,
        "pre-hello driver must not advertise WritePolicy::Forbidden"
    );

    let err_connecting = pre_driver
        .send_message(SendMessageReq {
            idempotency_key: IdempotencyKey::new("idem-e2e-connecting"),
            expected_sender: PrincipalId::from(common::ME),
            expected_mode: AccountMode::DelegatedUser,
            target: OutboundTarget::main_timeline(SPACE_ID),
            content: MessageContent::plain("connecting send"),
            silent: false,
            suppress_link_previews: false,
        })
        .await
        .unwrap_err();
    assert_eq!(err_connecting.code, ChannelErrorCode::UpstreamUnavailable);
    assert_eq!(err_connecting.retry, RetryDirective::Backoff);

    // Wait past `call_timeout` so the link transitions to `LinkStatus::Down`.
    tokio::time::sleep(Duration::from_millis(220)).await;
    let err_down = pre_driver
        .send_message(SendMessageReq {
            idempotency_key: IdempotencyKey::new("idem-e2e-down"),
            expected_sender: PrincipalId::from(common::ME),
            expected_mode: AccountMode::DelegatedUser,
            target: OutboundTarget::main_timeline(SPACE_ID),
            content: MessageContent::plain("down send"),
            silent: false,
            suppress_link_previews: false,
        })
        .await
        .unwrap_err();
    assert_eq!(err_down.code, ChannelErrorCode::UpstreamUnavailable);
    assert_eq!(err_down.retry, RetryDirective::Backoff);

    let _ = stop_pre_tx.send(true);
    accept_task.abort();

    // 2. Post-hello with read-only credential -> WriteForbidden (-32006).
    let dir_ro = tempfile::tempdir().unwrap();
    let mut ro_state = GatewayState::minimal();
    ro_state.scopes = vec!["chats.read".into(), "messages.read".into()];
    ro_state.write_mode = None;
    let gw_ro = MockGateway::start(ro_state).await;
    let (stop_ro_tx, stop_ro_rx) = watch::channel(false);
    let ro_driver = OpenLarkDriver::start(gw_ro.settings(dir_ro.path()), stop_ro_rx);
    let ro_hello = ro_driver.hello().await.unwrap();
    assert_eq!(ro_hello.write_policy, WritePolicy::Forbidden);

    let ro_err = ro_driver
        .send_message(SendMessageReq {
            idempotency_key: IdempotencyKey::new("idem-e2e-ro"),
            expected_sender: ro_hello.self_principal.id,
            expected_mode: AccountMode::DelegatedUser,
            target: OutboundTarget::main_timeline(SPACE_ID),
            content: MessageContent::plain("read-only rejected"),
            silent: false,
            suppress_link_previews: false,
        })
        .await
        .unwrap_err();
    assert_eq!(ro_err.code, ChannelErrorCode::WriteForbidden);
    assert_eq!(ro_err.code.json_rpc_code(), -32006);
    let _ = stop_ro_tx.send(true);

    // 3. Post-hello with full write capabilities -> send succeeds.
    let dir_ok = tempfile::tempdir().unwrap();
    let gw_ok = MockGateway::start(GatewayState::full()).await;
    let (stop_ok_tx, stop_ok_rx) = watch::channel(false);
    let ok_driver = OpenLarkDriver::start(gw_ok.settings(dir_ok.path()), stop_ok_rx);
    let ok_hello = ok_driver.hello().await.unwrap();
    assert_eq!(ok_hello.write_policy, WritePolicy::Allowed);

    let receipt = ok_driver
        .send_message(SendMessageReq {
            idempotency_key: IdempotencyKey::new("idem-e2e-ok"),
            expected_sender: ok_hello.self_principal.id,
            expected_mode: AccountMode::DelegatedUser,
            target: OutboundTarget::main_timeline(SPACE_ID),
            content: MessageContent::plain("writable send"),
            silent: false,
            suppress_link_previews: false,
        })
        .await
        .unwrap();
    assert!(receipt.locator.platform_id.is_some());
    let _ = stop_ok_tx.send(true);
}
