//! `channel.v2` conformance suite tests against `OpenLarkDriver` over real Unix Domain Sockets
//! (`NDJSON` + `SMV2` binary media) and WebSocket (`/ws` + HTTP `/v2/media`) backed by a hermetic
//! mock `openlark-gateway`.

mod common;

use std::time::Duration;

use serde_json::json;
use steve_channel_api::{
    CapabilityGapReason, CapabilityKey, ChannelDriver, ChannelErrorCode, ConfigureCapabilitiesReq, DisconnectReq,
    InboundEvent, NameResolutionSource, PrincipalRef, RevokeStatus, SubscribeFrom, SubscribeReq, TenantKind,
    TimestampMs, WritePolicy,
};
use steve_channel_conformance::{CaseVerdict, ConformanceConfig, ConformanceSuite, SkipReason, SuiteGroup};
use steve_channel_wire::{UnixChannelServer, WireChannelDriver, WireTiming, WsChannelServer};
use steve_plugin_openlark::driver::OpenLarkDriver;
use tokio::sync::watch;

use common::{GatewayState, HUB_TOKEN, MockGateway, PEER, SPACE_ID, TENANT_NAME, unique_socket_path};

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
    let hello = client.hello().await.unwrap();
    assert_eq!(hello.tenant.kind, TenantKind::Enterprise);
    assert_eq!(hello.tenant.name.as_deref(), Some(TENANT_NAME));
    assert!(hello.capabilities.directory.is_usable());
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

#[tokio::test]
async fn certifies_personal_account_without_org_metadata_or_directory() {
    let dir = tempfile::tempdir().unwrap();
    let gw = MockGateway::start(GatewayState::personal()).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);

    let sock = unique_socket_path(dir.path());
    let _server = UnixChannelServer::bind(&sock, driver.clone()).unwrap();

    let hello = driver.hello().await.unwrap();
    assert_eq!(hello.tenant.kind, TenantKind::Personal);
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
            "content": { "type": "text", "text": "ping @_user_1" },
            "mentions": [{ "user": "u_mention_only", "name": "Mentioned Colleague", "key": "@_user_1" }]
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
        rx: &mut tokio::sync::mpsc::Receiver<steve_channel_api::InboundBatch>,
        expected_source_id: &str,
    ) -> steve_channel_api::MessageCreatedEvent {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            let batch = tokio::time::timeout(rem, rx.recv()).await.expect("timed out waiting for message").unwrap();
            for env in batch.events {
                if let InboundEvent::MessageCreated(m) = env.payload
                    && m.locator.source_id.as_ref().map(|s| s.as_str()) == Some(expected_source_id)
                {
                    return m;
                }
            }
        }
    }

    // Tier 2: inline name populates persistent `name-book.json`.
    push_unnamed("om_t2", "u_cached_user", Some("Cached Carol")).await;
    let m1 = next_message(&mut rx, "om_t2").await;
    assert_eq!(m1.sender.display_name.as_deref(), Some("Cached Carol"));
    assert_eq!(m1.sender.name_source, Some(NameResolutionSource::MessageInline));

    // Tier 4a: unnamed sender resolved via lazy bounded `chats.members` pagination.
    push_unnamed("om_t4a", "u_member_only", None).await;
    let m2 = next_message(&mut rx, "om_t4a").await;
    assert_eq!(m2.sender.display_name.as_deref(), Some("Member From Scan"));
    assert_eq!(m2.sender.name_source, Some(NameResolutionSource::MemberScan));

    // Tier 4b: unnamed sender resolved via bounded surrounding `@mention` history window.
    push_unnamed("om_t4b", "u_mention_only", None).await;
    let m3 = next_message(&mut rx, "om_t4b").await;
    assert_eq!(m3.sender.display_name.as_deref(), Some("Mentioned Colleague"));
    assert_eq!(m3.sender.name_source, Some(NameResolutionSource::MentionWindow));

    // All tiers miss -> Unresolved with display_name = None (zero fake ID-prefix fallback).
    push_unnamed("om_unres", "u_ghost_999", None).await;
    let m4 = next_message(&mut rx, "om_unres").await;
    assert_eq!(m4.sender.display_name, None);
    assert_eq!(m4.sender.name_source, Some(NameResolutionSource::Unresolved));

    // Restart driver against the SAME data_dir: Tier 3 `name-book.json` resolves `u_cached_user`
    // even when a new message omits inline sender name!
    let _ = stop_tx.send(true);
    let (stop_tx2, stop_rx2) = watch::channel(false);
    let driver2 = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx2);
    // Wait for live gateway link + changes.subscribe before pushing the next event.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while driver2.health().await.unwrap().auth_state != steve_channel_api::AuthState::Ready {
        assert!(tokio::time::Instant::now() < deadline, "restarted driver did not reach Ready");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let (_sub2, mut rx2) = driver2.subscribe(SubscribeReq { from: SubscribeFrom::Now }).await.unwrap();
    push_unnamed("om_t3", "u_cached_user", None).await;
    let m5 = next_message(&mut rx2, "om_t3").await;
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
async fn certifies_bot_provider_with_dsh_live_turn_and_interactivity_over_unix_socket() {
    let dir = tempfile::tempdir().unwrap();
    let gw = MockGateway::start(GatewayState::bot()).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);

    let sock = unique_socket_path(dir.path());
    let _server = UnixChannelServer::bind(&sock, driver).unwrap();

    let client = WireChannelDriver::connect_unix(&sock, WireTiming::default()).await.unwrap();
    let hello = client.hello().await.unwrap();
    assert_eq!(hello.account_mode, steve_channel_api::AccountMode::Bot);
    assert!(hello.capabilities.live_turn.is_usable());
    assert!(hello.capabilities.interactivity.is_usable());
    assert!(hello.capabilities.cards.spec().unwrap().can_send_outbound);
    drop(client);

    let harness = gw.harness();
    let cfg = conformance_cfg();
    let report = ConformanceSuite::run_unix(&sock, WireTiming::default(), Some(&harness), &cfg).await.unwrap();
    eprintln!("{report}");
    report.assert_certified();

    assert!(
        report.cases_in(SuiteGroup::TLiveTurn).iter().all(|c| c.verdict == CaseVerdict::Passed),
        "Bot openlark MUST pass every T-LiveTurn conformance case"
    );
    assert!(
        report.cases_in(SuiteGroup::TInteractive).iter().all(|c| c.verdict == CaseVerdict::Passed),
        "Bot openlark MUST pass every T-Interactive conformance case"
    );
    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn bot_live_turn_renders_dsh_card_uploads_loading_gif_prevalidates_callbacks_and_terminalizes() {
    use steve_channel_api::{
        AccountMode, ActivityStatus, CloseTurnReq, IdempotencyKey, InteractionAction, MessageContent, OpenTurnReq,
        OutboundTarget, PrincipalId, ToolCategory, TurnEvent, TurnEventReq, TurnId, TurnPlanItem, TurnPlanStatus,
        TurnTerminalStatus,
    };

    let dir = tempfile::tempdir().unwrap();
    let gw = MockGateway::start(GatewayState::bot()).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);

    let hello = driver.hello().await.unwrap();
    assert_eq!(hello.account_mode, AccountMode::Bot);
    let self_id = hello.self_principal.id.clone();

    let turn_id = TurnId::new("turn_dsh_verify_1");
    let handle = driver
        .open_turn(OpenTurnReq {
            turn_id: turn_id.clone(),
            idempotency_key: IdempotencyKey::new("idem-dsh-open-1"),
            expected_sender: self_id.clone(),
            expected_mode: AccountMode::Bot,
            target: OutboundTarget::main_timeline(SPACE_ID),
            requester: PrincipalRef::human(PEER, "Bob"),
            can_stop: true,
            locale: Some("zh-CN".to_string()),
        })
        .await
        .unwrap();
    let card_msg_id = handle.locator.as_ref().unwrap().source_id.as_ref().unwrap().as_str().to_string();

    // Verify loading.gif uploaded and referenced as custom_icon on initial Card 2.0 (NO header while running).
    {
        let st = gw.state.lock().await;
        let card = st.cards.get(&card_msg_id).expect("initial live card stored");
        assert_eq!(card["schema"], "2.0");
        assert!(card.get("header").is_none());
        let elems = card["body"]["elements"].as_array().unwrap();
        let panel = elems.iter().find(|e| e["element_id"] == "execution_panel").unwrap();
        assert_eq!(panel["expanded"], true);
        assert_eq!(panel["elements"][0]["icon"]["tag"], "custom_icon");
        assert!(elems.iter().any(|e| e["element_id"] == "turn_stop"));
    }

    // Stream reasoning + tool activity + plan (structural transitions flush immediately).
    driver
        .push_turn_event(TurnEventReq {
            turn_id: turn_id.clone(),
            seq: 1,
            event: TurnEvent::ReasoningDelta { text: "Checking build logs".to_string() },
        })
        .await
        .unwrap();
    driver
        .push_turn_event(TurnEventReq {
            turn_id: turn_id.clone(),
            seq: 2,
            event: TurnEvent::ActivityStarted {
                activity_id: "a1".to_string(),
                category: ToolCategory::Shell,
                name: "cargo test".to_string(),
                detail: Some("running suite".to_string()),
            },
        })
        .await
        .unwrap();
    driver
        .push_turn_event(TurnEventReq {
            turn_id: turn_id.clone(),
            seq: 3,
            event: TurnEvent::PlanReplaced {
                items: vec![TurnPlanItem { content: "Fix issue".to_string(), status: TurnPlanStatus::InProgress }],
            },
        })
        .await
        .unwrap();

    // Verify unauthorized bystander click on TurnStop is rejected locally at plugin pre-validation!
    let (_sub, mut rx) = driver.subscribe(SubscribeReq { from: SubscribeFrom::Now }).await.unwrap();
    let (stop_action_id, stop_vals) = InteractionAction::TurnStop { turn_id: turn_id.clone() }.to_action_and_values();
    {
        let mut st = gw.state.lock().await;
        st.broadcast_change(json!({
            "kind": "interaction",
            "chat": SPACE_ID,
            "message_id": card_msg_id,
            "interaction_id": "int_bystander_stop",
            "deadline_ms": 2500,
            "action_id": stop_action_id.as_str(),
            "values": stop_vals,
            "actor": { "id": "u_stranger_99", "name": "Stranger", "kind": "user" },
            "at_ms": TimestampMs::now_utc().as_i64(),
        }));
    }
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(
        rx.try_recv().is_err(),
        "bystander callback must be rejected locally without forwarding InteractionTriggered to Hub"
    );
    {
        let st = gw.state.lock().await;
        assert!(
            st.interaction_acks.iter().any(|(id, body)| {
                id == "int_bystander_stop" && body.get("kind").and_then(|v| v.as_str()) == Some("toast")
            }),
            "local pre-validation rejection must send toast ack to gateway"
        );
    }

    // Graceful shutdown terminalizes the active card to Cancelled (grey header, collapsed panel, no stop button).
    let closed_n = driver.shutdown_live_turns().await;
    assert_eq!(closed_n, 1);
    {
        let st = gw.state.lock().await;
        let card = st.cards.get(&card_msg_id).unwrap();
        assert_eq!(card["header"]["template"], "grey");
        let elems = card["body"]["elements"].as_array().unwrap();
        assert_eq!(elems[0]["expanded"], false);
        assert!(!elems.iter().any(|e| e["element_id"] == "turn_stop"));
    }

    // Failed initial card open degrades gracefully to plain-text fallback on close_turn.
    {
        let mut st = gw.state.lock().await;
        st.send_faults.push_back(common::GatewayFault {
            code: "upstream_unavailable".to_string(),
            retry_after_ms: None,
            scope: None,
        });
    }
    let fb_turn = TurnId::new("turn_dsh_fallback");
    let fb_handle = driver
        .open_turn(OpenTurnReq {
            turn_id: fb_turn.clone(),
            idempotency_key: IdempotencyKey::new("idem-dsh-fb-open"),
            expected_sender: self_id.clone(),
            expected_mode: AccountMode::Bot,
            target: OutboundTarget::main_timeline(SPACE_ID),
            requester: PrincipalRef::human(PEER, "Bob"),
            can_stop: true,
            locale: Some("zh-CN".to_string()),
        })
        .await
        .unwrap();
    assert!(fb_handle.locator.is_none());
    let fb_rcpt = driver
        .close_turn(CloseTurnReq {
            turn_id: fb_turn,
            idempotency_key: IdempotencyKey::new("idem-dsh-fb-close"),
            expected_sender: self_id,
            expected_mode: AccountMode::Bot,
            status: TurnTerminalStatus::Completed,
            final_markdown: Some("Plain-text fallback answer.".to_string()),
            error: None,
            usage: None,
            footer: None,
        })
        .await
        .unwrap();
    assert!(fb_rcpt.primary_locator.is_some());
    assert!(!fb_rcpt.degradations.is_empty());
    let _ = (ActivityStatus::Succeeded, MessageContent::plain(""), PrincipalId::new("x"));
    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn delegated_user_reports_live_turn_mode_unsupported_maps_230011_and_dedups_redeliveries() {
    use steve_channel_api::{
        AccountMode, IdempotencyKey, MessageContent, MessageLocator, OutboundTarget, SendMessageReq, ThreadTarget,
    };

    let dir = tempfile::tempdir().unwrap();
    let gw = MockGateway::start(GatewayState::full()).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);

    let hello = driver.hello().await.unwrap();
    assert_eq!(hello.account_mode, AccountMode::DelegatedUser);
    assert_eq!(hello.capabilities.live_turn.gap_reason(), Some(&CapabilityGapReason::ModeUnsupported));
    assert_eq!(hello.capabilities.interactivity.gap_reason(), Some(&CapabilityGapReason::ModeUnsupported));

    // Feishu 230011 (withdrawn root message) maps cleanly to ChannelErrorCode::MessageNotFound.
    gw.state.lock().await.send_faults.push_back(common::GatewayFault {
        code: "230011".to_string(),
        retry_after_ms: None,
        scope: None,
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
