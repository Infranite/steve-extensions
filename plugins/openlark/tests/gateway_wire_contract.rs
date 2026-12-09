//! Strict `openlark-protocol` v0 wire-contract round-trip tests using 100% sanitized synthetic
//! JSON fixtures (no private organization names, real user/chat IDs, or real domains).
//!
//! Verifies all gateway RPC request payloads against `#[serde(deny_unknown_fields)]` mirrors of
//! `openlark-protocol` and validates real gateway response/event shapes from gateway PRs #44–#50:
//! - `changes.subscribe` valid `ChangeKind`s
//! - `card_raw.v1` (`Content::Card` with `actions: BTreeMap<String, CardActionLink>`, `raw`, `raw_omitted`, `schema`)
//! - `system_messages.v1` (`Content::System` resolved + `unknown: true` structured fallback)
//! - `reactions_events.v1` (plural feature name + nested `Change.reaction` `ReactionChange` origins)
//! - `outbound_rich.v1` (`messages.send`, `messages.reply`, `messages.edit`, `messages.recall`,
//!   `reactions.add`/`remove`, `PUT /v0/uploads?name=`)
//! - `history_time.v1` / `threads.v1` (`messages.history` with `at_ms`/`at_direction`/`after`/`before`/`thread`,
//!   `messages.get` with `{"message"}` only)
//! - `im.v1` / `chat_members.v1` (`chats.list` + `chats.members` `next_cursor`, fail-closed `complete: None`)
//! - `org.v1` (`people.get`, `org.root`, `org.department`, `org.report_line`, `org.reports`, `people.search`)
//! - `im_avatars.v1` (direct CDN `avatar_url` allowlist + proxied `avatar_ref`)

mod common;

use std::time::Duration;

use serde_json::json;
use steve_channel_api::{
    AccountMode, AckBatchReq, ActorOrigin, AssetId, AttachmentRef, CardAction, CardTone, ChannelDriver,
    ChannelErrorCode, ContentBlock, ContentFidelity, ContentProvenance, DeleteMessageReq, DepartmentId,
    DepartmentListReq, DepartmentMembersReq, DirectoryLookupReq, DirectorySearchReq, EditMessageReq, EmojiRef,
    ErrorDetail, GetMessagesReq, HistoryOrder, HistoryReq, IdempotencyKey, InboundEvent, InlineNode, MediaDownloadReq,
    MediaKind, MediaUploadReq, MemberListReq, MessageContent, MessageLocator, OutboundTarget, PrincipalId,
    PrincipalRef, ProfileLookupReq, ReactionOp, ReactionReq, ReactionValue, RemoteSpaceId, SendMessageReq,
    SpaceListReq, StreamGapReason, SubscribeFrom, SubscribeReq, SubscriptionId, SystemNoticeKind, TenantKind,
    ThreadHistoryReq, ThreadId, ThreadTarget, TimestampMs,
};
use steve_plugin_openlark::driver::{OpenLarkDriver, ReactionClock};
use steve_plugin_openlark::gateway::wire;
use tokio::sync::watch;

use common::{
    GatewayFault, GatewayState, ME, MockGateway, OrgDeptPageFixture, PEER, SPACE_ID, StrictChangeKind,
    StrictChangesSubscribe, StrictMessagesEdit, StrictMessagesGet, StrictMessagesHistory, StrictMessagesRecall,
    StrictMessagesReply, StrictMessagesSend, StrictOrgDepartment, StrictOrgReports, StrictOrgRoot, StrictPeopleGet,
    StrictReactionParams, StrictReactionsList, StrictUserParams, UploadFault,
};

async fn next_envelope<F>(
    rx: &mut tokio::sync::mpsc::Receiver<steve_channel_api::InboundBatch>,
    mut predicate: F,
) -> steve_channel_api::InboundEnvelope
where
    F: FnMut(&InboundEvent) -> bool,
{
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        let batch = tokio::time::timeout(rem, rx.recv()).await.expect("timed out waiting for inbound event").unwrap();
        for env in batch.events {
            if predicate(&env.payload) {
                return env;
            }
        }
    }
}

async fn next_event<F>(
    rx: &mut tokio::sync::mpsc::Receiver<steve_channel_api::InboundBatch>,
    predicate: F,
) -> InboundEvent
where
    F: FnMut(&InboundEvent) -> bool,
{
    next_envelope(rx, predicate).await.payload
}

#[tokio::test]
async fn changes_subscribe_sends_only_valid_openlark_protocol_change_kinds() {
    let dir = tempfile::tempdir().unwrap();
    let gw = MockGateway::start(GatewayState::full()).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);
    let _hello = driver.hello().await.unwrap();

    // Deterministically await background feeder subscription.
    gw.wait_for_subscribe_gen(0).await;
    let sub_params = gw
        .state
        .lock()
        .await
        .rpc_calls
        .iter()
        .find(|(m, _)| m == "changes.subscribe")
        .map(|(_, p)| p.clone())
        .expect("driver must send changes.subscribe");

    let parsed: StrictChangesSubscribe =
        serde_json::from_value(sub_params).expect("changes.subscribe must pass deny_unknown_fields");
    assert!(parsed.from_head);
    assert_eq!(parsed.after, None);
    assert_eq!(
        parsed.kinds,
        vec![StrictChangeKind::Message, StrictChangeKind::Chat, StrictChangeKind::Reaction, StrictChangeKind::Gap]
    );

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn changes_subscribe_succeeds_with_messages_read_only_without_chats_read() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = GatewayState::minimal();
    state.features = vec!["im.v1".into(), "changes.v1".into()];
    // Only `messages.read` — NO `chats.read`! Real gateway rejects `"chat"` with `scope`.
    state.scopes = vec!["messages.read".into()];
    let gw = MockGateway::start(state).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);
    let _hello = driver.hello().await.unwrap();

    gw.wait_for_subscribe_gen(0).await;
    let sub_params = gw
        .state
        .lock()
        .await
        .rpc_calls
        .iter()
        .find(|(m, _)| m == "changes.subscribe")
        .map(|(_, p)| p.clone())
        .expect("changes.subscribe must succeed with messages.read alone");
    let parsed: StrictChangesSubscribe = serde_json::from_value(sub_params).unwrap();
    assert_eq!(parsed.kinds, vec![StrictChangeKind::Message, StrictChangeKind::Reaction, StrictChangeKind::Gap]);

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn card_raw_v1_card_2_and_card_1_json_with_actions_map_round_trip() {
    // 1. Direct wire deserialization of sanitized PR #46 Card 2.0 JSON (`actions` is a JSON object!).
    let card2_json = json!({
        "id": "7200000000000000101",
        "om": "om_synthetic_card_200",
        "chat": SPACE_ID,
        "sender": { "id": "7100000000000000900", "name": "Release Bot", "kind": "bot" },
        "created_ms": 1_730_000_010_000_i64,
        "content": {
            "type": "card",
            "title": "Canary Rollout",
            "markdown": "## Stage 2\nAll synthetic checks passed.",
            "summary": "Canary Rollout",
            "raw": {
                "schema": "2.0",
                "header": {
                    "title": { "tag": "plain_text", "content": "Canary Rollout" },
                    "subtitle": { "tag": "plain_text", "content": "Cluster East" },
                    "template": "orange"
                },
                "body": {
                    "elements": [
                        { "tag": "markdown", "content": "## Stage 2\nAll synthetic checks passed." },
                        {
                            "tag": "button",
                            "element_id": "act_open_runbook",
                            "text": { "tag": "plain_text", "content": "Open Runbook" },
                            "behaviors": [{ "type": "open_url", "default_url": "https://docs.example.invalid/runbook/42" }]
                        }
                    ]
                }
            },
            "schema": "2.0",
            "card_id": "card_synthetic_42",
            "attachments": [
                {
                    "type": "image",
                    "ref": "m.71001.72001.aW1nX2NhcmQ",
                    "key": "img_synthetic_card_1",
                    "width": 640,
                    "height": 360
                }
            ],
            "actions": {
                "act_open_runbook": {
                    "method": "open_url",
                    "url": "https://docs.example.invalid/runbook/42"
                },
                "act_internal_cb": {
                    "method": "post"
                }
            }
        }
    });
    let parsed_card2: wire::Message =
        serde_json::from_value(card2_json.clone()).expect("Card 2.0 with actions map must deserialize cleanly");
    assert_eq!(parsed_card2.om.as_deref(), Some("om_synthetic_card_200"));
    assert_eq!(parsed_card2.content.schema.as_deref(), Some("2.0"));
    assert_eq!(parsed_card2.content.actions.len(), 2);

    // 2. Card 1.0 with `raw_omitted: true` and `raw: {}` still preserves rendered markdown and link actions.
    let card1_omitted_json = json!({
        "id": "7200000000000000102",
        "om": "om_synthetic_card_100",
        "chat": SPACE_ID,
        "sender": { "id": "7100000000000000900", "name": "Alert Bot", "kind": "bot" },
        "created_ms": 1_730_000_020_000_i64,
        "content": {
            "type": "card",
            "title": "Latency Alert",
            "markdown": "P99 exceeded threshold in staging.",
            "summary": "Latency Alert",
            "raw": {},
            "raw_omitted": true,
            "schema": "1.0",
            "actions": {
                "act_dashboard": {
                    "method": "open_url",
                    "url": "https://status.example.invalid/incidents/7"
                }
            }
        }
    });

    // 3. End-to-end stream round-trip through OpenLarkDriver.
    let dir = tempfile::tempdir().unwrap();
    let gw = MockGateway::start(GatewayState::full()).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);
    let _ = driver.hello().await.unwrap();
    let (_sub, mut rx) = driver.subscribe(SubscribeReq { from: SubscribeFrom::Now }).await.unwrap();

    {
        let mut st = gw.state.lock().await;
        st.broadcast_change(json!({
            "kind": "message",
            "op": "upsert",
            "chat": SPACE_ID,
            "at_ms": 1_730_000_010_000_i64,
            "message": card2_json,
        }));
        st.broadcast_change(json!({
            "kind": "message",
            "op": "upsert",
            "chat": SPACE_ID,
            "at_ms": 1_730_000_020_000_i64,
            "message": card1_omitted_json,
        }));
    }

    let ev1 = next_event(&mut rx, |e| {
        matches!(e, InboundEvent::MessageCreated(m) if m.locator.source_id.as_ref().map(|s| s.as_str()) == Some("7200000000000000101"))
    })
    .await;
    let InboundEvent::MessageCreated(m1) = ev1 else { unreachable!() };
    assert_eq!(m1.locator.platform_id.as_ref().map(|p| p.as_str()), Some("om_synthetic_card_200"));
    let Some(ContentBlock::Card { card }) = m1.content.blocks.first() else {
        panic!("expected ContentBlock::Card, got {:?}", m1.content.blocks);
    };
    let header = card.header.as_ref().expect("card header extracted from raw.header");
    assert_eq!(header.title, "Canary Rollout");
    assert_eq!(header.subtitle.as_deref(), Some("Cluster East"));
    assert_eq!(header.tone, CardTone::Warn);
    assert!(card.body.iter().any(|b| matches!(b, ContentBlock::Attachment { attachment } if attachment.asset_id.as_str() == "m.71001.72001.aW1nX2NhcmQ")));
    assert_eq!(
        card.actions,
        vec![CardAction::Link {
            label: "Open Runbook".to_string(),
            url: "https://docs.example.invalid/runbook/42".to_string(),
        }]
    );

    let ev2 = next_event(&mut rx, |e| {
        matches!(e, InboundEvent::MessageCreated(m) if m.locator.source_id.as_ref().map(|s| s.as_str()) == Some("7200000000000000102"))
    })
    .await;
    let InboundEvent::MessageCreated(m2) = ev2 else { unreachable!() };
    let Some(ContentBlock::Card { card: card2 }) = m2.content.blocks.first() else {
        panic!("expected ContentBlock::Card for raw_omitted card");
    };
    assert_eq!(
        card2.actions,
        vec![CardAction::Link {
            label: "Open link".to_string(),
            url: "https://status.example.invalid/incidents/7".to_string(),
        }]
    );

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn system_messages_v1_resolved_and_unknown_fallback_round_trip() {
    let dir = tempfile::tempdir().unwrap();
    let gw = MockGateway::start(GatewayState::full()).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);
    let _ = driver.hello().await.unwrap();
    let (_sub, mut rx) = driver.subscribe(SubscribeReq { from: SubscribeFrom::Now }).await.unwrap();

    {
        let mut st = gw.state.lock().await;
        // Resolved system notice (PR #44).
        st.broadcast_change(json!({
            "kind": "message",
            "op": "upsert",
            "chat": SPACE_ID,
            "at_ms": 1_730_000_030_000_i64,
            "message": {
                "id": "7200000000000000201",
                "chat": SPACE_ID,
                "sender": { "id": "0", "kind": "system" },
                "created_ms": 1_730_000_030_000_i64,
                "content": {
                    "type": "system",
                    "text": "Ada invited Bob to the group.",
                    "system_type": 7
                }
            }
        }));
        // Unknown / unexpanded system notice (PR #44 structured fallback).
        st.broadcast_change(json!({
            "kind": "message",
            "op": "upsert",
            "chat": SPACE_ID,
            "at_ms": 1_730_000_040_000_i64,
            "message": {
                "id": "7200000000000000202",
                "chat": SPACE_ID,
                "sender": { "id": "0", "kind": "system" },
                "created_ms": 1_730_000_040_000_i64,
                "content": {
                    "type": "system",
                    "system_type": 999,
                    "unknown": true,
                    "reason": "missing_template",
                    "summary": "Ada, Platform Ops",
                    "native_url": "https://applink.example.invalid/client/chat/open?chatId=71001&position=12"
                }
            }
        }));
    }

    let ev1 = next_event(&mut rx, |e| matches!(e, InboundEvent::SystemNotice(_))).await;
    let InboundEvent::SystemNotice(n1) = ev1 else { unreachable!() };
    assert_eq!(n1.notice_kind, SystemNoticeKind::MemberJoined);
    assert_eq!(n1.content.provenance.fidelity, ContentFidelity::Full);
    assert_eq!(n1.content.plain_fallback, "Ada invited Bob to the group.");

    let ev2 = next_event(&mut rx, |e| matches!(e, InboundEvent::SystemNotice(_))).await;
    let InboundEvent::SystemNotice(n2) = ev2 else { unreachable!() };
    assert_eq!(n2.content.provenance.fidelity, ContentFidelity::SummaryOnly);
    assert_eq!(n2.content.plain_fallback, "Ada, Platform Ops");
    assert_eq!(
        n2.content.provenance.native_url.as_deref(),
        Some("https://applink.example.invalid/client/chat/open?chatId=71001&position=12")
    );
    assert_eq!(n2.content.provenance.platform_type.as_deref(), Some("feishu_system_999"));

    // Verify legacy `type: "other", lark_type: "system"` routes cleanly to `SystemNotice` with
    // structured `UnsupportedCategory::System` and is excluded from `list_history` / `get_messages`.
    {
        let mut st = gw.state.lock().await;
        st.messages.insert(
            "7200000000000000203".to_string(),
            json!({
                "id": "7200000000000000203",
                "chat": SPACE_ID,
                "sender": { "id": "0", "name": "系统消息" },
                "created_ms": 1_730_000_045_000_i64,
                "content": {
                    "type": "other",
                    "lark_type": "system",
                    "summary": "[system message]"
                }
            }),
        );
        st.broadcast_change(json!({
            "kind": "message",
            "op": "upsert",
            "chat": SPACE_ID,
            "at_ms": 1_730_000_045_000_i64,
            "message": {
                "id": "7200000000000000203",
                "chat": SPACE_ID,
                "sender": { "id": "0", "name": "系统消息" },
                "created_ms": 1_730_000_045_000_i64,
                "content": {
                    "type": "other",
                    "lark_type": "system",
                    "summary": "[system message]"
                }
            }
        }));
    }

    let ev3 = next_event(&mut rx, |e| matches!(e, InboundEvent::SystemNotice(_))).await;
    let InboundEvent::SystemNotice(n3) = ev3 else { unreachable!() };
    assert_eq!(n3.notice_kind, SystemNoticeKind::Other);
    assert!(n3.actor.is_none());
    assert!(matches!(
        n3.content.blocks.as_slice(),
        [steve_channel_api::ContentBlock::Unsupported { unsupported }]
            if unsupported.category == steve_channel_api::UnsupportedCategory::System
                && unsupported.platform_type == "feishu_system"
                && unsupported.title.is_none()
    ));
    let hist_with_legacy = driver
        .list_history(steve_channel_api::HistoryReq {
            space_id: SPACE_ID.into(),
            from_ms: TimestampMs::new(1_730_000_044_000),
            to_ms: TimestampMs::new(1_730_000_046_000),
            limit: 10,
            order: steve_channel_api::HistoryOrder::Asc,
            page_token: None,
        })
        .await
        .unwrap();
    assert!(hist_with_legacy.messages.is_empty(), "{hist_with_legacy:?}");
    let get_with_legacy = driver
        .get_messages(GetMessagesReq { locators: vec![MessageLocator::from_source(SPACE_ID, "7200000000000000203")] })
        .await
        .unwrap();
    assert_eq!(get_with_legacy, vec![None]);

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn reactions_events_v1_feature_name_and_nested_reaction_change_origins() {
    // 1. Verify old singular typo `reaction_events.v1` does NOT enable inbound reactions.
    {
        let dir = tempfile::tempdir().unwrap();
        let mut st = GatewayState::minimal();
        st.features.push("reaction_events.v1".to_string());
        let gw = MockGateway::start(st).await;
        let (stop_tx, stop_rx) = watch::channel(false);
        let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);
        let hello = driver.hello().await.unwrap();
        assert!(!hello.capabilities.reactions.spec().unwrap().receives_inbound_reactions);
        let _ = stop_tx.send(true);
    }

    // 2. Verify real `reactions_events.v1` enables inbound reactions + nested `Change.reaction` round-trip.
    let dir = tempfile::tempdir().unwrap();
    let gw = MockGateway::start(GatewayState::full()).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);
    let hello = driver.hello().await.unwrap();
    let rx_spec = hello.capabilities.reactions.spec().unwrap();
    assert!(rx_spec.receives_inbound_reactions);
    assert!(rx_spec.distinguishes_manual_origin);

    let (_sub, mut rx) = driver.subscribe(SubscribeReq { from: SubscribeFrom::Now }).await.unwrap();
    {
        let mut st = gw.state.lock().await;
        // Peer add.
        st.broadcast_change(json!({
            "kind": "reaction",
            "op": "upsert",
            "message_id": "7200000000000000301",
            "chat": SPACE_ID,
            "mine": false,
            "at_ms": 1_730_000_050_000_i64,
            "reaction": {
                "action": "add",
                "emoji": "THUMBSUP",
                "user": { "id": PEER, "name": "Bob", "kind": "user" },
                "at_ms": 1_730_000_050_000_i64,
                "mine": false,
                "auto": false
            }
        }));
        // Self manual remove.
        st.broadcast_change(json!({
            "kind": "reaction",
            "op": "delete",
            "message_id": "7200000000000000301",
            "chat": SPACE_ID,
            "mine": true,
            "at_ms": 1_730_000_051_000_i64,
            "reaction": {
                "action": "remove",
                "emoji": "THUMBSUP",
                "user": { "id": ME, "name": "Ada", "kind": "user" },
                "at_ms": 1_730_000_051_000_i64,
                "mine": true,
                "auto": false
            }
        }));
        // Self automatic add initiated via gateway (`auto: true`).
        st.broadcast_change(json!({
            "kind": "reaction",
            "op": "upsert",
            "message_id": "7200000000000000301",
            "chat": SPACE_ID,
            "mine": true,
            "at_ms": 1_730_000_052_000_i64,
            "reaction": {
                "action": "add",
                "emoji": "OK",
                "user": { "id": ME, "name": "Ada", "kind": "user" },
                "at_ms": 1_730_000_052_000_i64,
                "mine": true,
                "auto": true
            }
        }));
    }

    let e1 = next_event(&mut rx, |e| matches!(e, InboundEvent::ReactionChanged(_))).await;
    let InboundEvent::ReactionChanged(r1) = e1 else { unreachable!() };
    assert_eq!(r1.actor_origin, ActorOrigin::Peer);
    assert_eq!(r1.op, ReactionOp::Add);
    assert_eq!(r1.emoji, EmojiRef::unicode("👍"));

    let e2 = next_event(&mut rx, |e| matches!(e, InboundEvent::ReactionChanged(_))).await;
    let InboundEvent::ReactionChanged(r2) = e2 else { unreachable!() };
    assert_eq!(r2.actor_origin, ActorOrigin::SelfManual);
    assert_eq!(r2.op, ReactionOp::Remove);

    let e3 = next_event(&mut rx, |e| matches!(e, InboundEvent::ReactionChanged(_))).await;
    let InboundEvent::ReactionChanged(r3) = e3 else { unreachable!() };
    assert_eq!(r3.actor_origin, ActorOrigin::SelfViaPlugin { idempotency_key: None });
    assert_eq!(r3.op, ReactionOp::Add);

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn realtime_structured_reaction_without_inline_name_resolves_name_book_and_self_identity() {
    let dir = tempfile::tempdir().unwrap();
    let gw = MockGateway::start(GatewayState::full()).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);
    let hello = driver.hello().await.unwrap();
    let expected_self_name = hello.self_principal.display_name.clone();
    assert!(expected_self_name.is_some(), "MockGateway self identity must carry display_name");

    let (_sub, mut rx) = driver.subscribe(SubscribeReq { from: SubscribeFrom::Now }).await.unwrap();
    {
        let mut st = gw.state.lock().await;
        // First seed PEER display name into `name_book` via a named reaction.
        st.broadcast_change(json!({
            "kind": "reaction",
            "op": "upsert",
            "message_id": "7200000000000000401",
            "chat": SPACE_ID,
            "mine": false,
            "at_ms": 1_730_000_060_000_i64,
            "reaction": {
                "action": "add",
                "emoji": "THUMBSUP",
                "user": { "id": PEER, "name": "Bob", "kind": "user" },
                "at_ms": 1_730_000_060_000_i64,
                "mine": false,
                "auto": false
            }
        }));
        // Then emit a PEER structured reaction WITHOUT inline name -> resolves from `name_book`.
        st.broadcast_change(json!({
            "kind": "reaction",
            "op": "upsert",
            "message_id": "7200000000000000402",
            "chat": SPACE_ID,
            "mine": false,
            "at_ms": 1_730_000_061_000_i64,
            "reaction": {
                "action": "add",
                "emoji": "SMILE",
                "user": { "id": PEER, "kind": "user" },
                "at_ms": 1_730_000_061_000_i64,
                "mine": false,
                "auto": false
            }
        }));
        // And emit a self structured reaction WITHOUT inline name -> resolves from gateway `identity`.
        st.broadcast_change(json!({
            "kind": "reaction",
            "op": "upsert",
            "message_id": "7200000000000000403",
            "chat": SPACE_ID,
            "mine": true,
            "at_ms": 1_730_000_062_000_i64,
            "reaction": {
                "action": "add",
                "emoji": "FullMoonFace",
                "user": { "id": ME, "kind": "user" },
                "at_ms": 1_730_000_062_000_i64,
                "mine": true,
                "auto": false
            }
        }));
    }

    let _seed = next_event(&mut rx, |e| matches!(e, InboundEvent::ReactionChanged(_))).await;
    let e_peer = next_event(&mut rx, |e| matches!(e, InboundEvent::ReactionChanged(_))).await;
    let InboundEvent::ReactionChanged(r_peer) = e_peer else { unreachable!() };
    assert_eq!(r_peer.actor.display_name.as_deref(), Some("Bob"));
    assert_eq!(r_peer.actor.name_source, Some(steve_channel_api::NameResolutionSource::CachedRoster));

    let e_self = next_event(&mut rx, |e| matches!(e, InboundEvent::ReactionChanged(_))).await;
    let InboundEvent::ReactionChanged(r_self) = e_self else { unreachable!() };
    assert_eq!(r_self.actor.display_name, expected_self_name);
    assert_eq!(r_self.emoji, EmojiRef::unicode("🌝"));

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn outbound_send_reply_edit_recall_reactions_and_upload_match_deny_unknown_fields() {
    let dir = tempfile::tempdir().unwrap();
    let gw = MockGateway::start(GatewayState::full()).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);
    let hello = driver.hello().await.unwrap();
    let self_id = hello.self_principal.id.clone();

    // 1. Plain text send with `@mention` + >64-char idempotency key normalized for gateway.
    let long_key = format!("idem-contract-{}", "k".repeat(70));
    let mention_content = MessageContent::from_blocks(
        vec![ContentBlock::Paragraph {
            inlines: vec![
                InlineNode::text("Hello "),
                InlineNode::mention_user(PrincipalRef::human(PEER, "Bob"), false),
                InlineNode::text("!"),
            ],
        }],
        ContentProvenance::default(),
    );
    let sent_text = driver
        .send_message(SendMessageReq {
            idempotency_key: IdempotencyKey::new(long_key),
            expected_sender: self_id.clone(),
            expected_mode: AccountMode::DelegatedUser,
            target: OutboundTarget::main_timeline(SPACE_ID),
            content: mention_content,
            silent: false,
            suppress_link_previews: false,
        })
        .await
        .unwrap();
    assert!(
        sent_text.locator.platform_id.as_ref().is_some_and(|p| p.as_str().starts_with("om_open_")),
        "om field from gateway response must populate locator.platform_id"
    );

    // 2. Rich post markdown send.
    let rich_content = MessageContent::from_blocks(
        vec![
            ContentBlock::Heading { level: 2, inlines: vec![InlineNode::text("Status")] },
            ContentBlock::Paragraph {
                inlines: vec![InlineNode::styled(
                    steve_channel_api::TextStyleFlags::NONE.bold(),
                    vec![InlineNode::text("All green")],
                )],
            },
        ],
        ContentProvenance::default(),
    );
    let sent_post = driver
        .send_message(SendMessageReq {
            idempotency_key: IdempotencyKey::new("idem-contract-post"),
            expected_sender: self_id.clone(),
            expected_mode: AccountMode::DelegatedUser,
            target: OutboundTarget::main_timeline(SPACE_ID),
            content: rich_content,
            silent: false,
            suppress_link_previews: false,
        })
        .await
        .unwrap();

    // 3. Main-timeline quote reply -> `messages.reply` with `in_thread: false`, NO `chat`.
    let _quote_reply = driver
        .send_message(SendMessageReq {
            idempotency_key: IdempotencyKey::new("idem-contract-quote"),
            expected_sender: self_id.clone(),
            expected_mode: AccountMode::DelegatedUser,
            target: OutboundTarget {
                space_id: SPACE_ID.into(),
                thread: ThreadTarget::MainTimeline,
                reply_to: Some(sent_text.locator.clone()),
                broadcast_to_space: false,
            },
            content: MessageContent::plain("quoting main message"),
            silent: false,
            suppress_link_previews: false,
        })
        .await
        .unwrap();

    // 4. Start thread from message -> `messages.reply` with `in_thread: true`, NO `chat`.
    let thread_start = driver
        .send_message(SendMessageReq {
            idempotency_key: IdempotencyKey::new("idem-contract-thread-start"),
            expected_sender: self_id.clone(),
            expected_mode: AccountMode::DelegatedUser,
            target: OutboundTarget {
                space_id: SPACE_ID.into(),
                thread: ThreadTarget::StartFromMessage { locator: sent_text.locator.clone() },
                reply_to: None,
                broadcast_to_space: false,
            },
            content: MessageContent::plain("first thread reply"),
            silent: false,
            suppress_link_previews: false,
        })
        .await
        .unwrap();
    let tid = thread_start.thread_id.clone().expect("thread_id returned");

    // 5. Orthogonal quote reply inside existing thread -> `messages.reply` with `thread` + `reply_to`, NO `chat` / `message`.
    let _thread_quote = driver
        .send_message(SendMessageReq {
            idempotency_key: IdempotencyKey::new("idem-contract-thread-quote"),
            expected_sender: self_id.clone(),
            expected_mode: AccountMode::DelegatedUser,
            target: OutboundTarget {
                space_id: SPACE_ID.into(),
                thread: ThreadTarget::Existing { thread_id: tid.clone() },
                reply_to: Some(thread_start.locator.clone()),
                broadcast_to_space: false,
            },
            content: MessageContent::plain("quoting inside thread"),
            silent: false,
            suppress_link_previews: false,
        })
        .await
        .unwrap();

    // 6. Upload image & file via `PUT /v0/uploads?name=...` and send strict `Content::Image` & `Content::File`.
    let png_bytes = b"\x89PNG\r\n\x1a\nsynthetic-img".to_vec();
    let img_up = driver
        .upload_media(MediaUploadReq {
            expected_sender: self_id.clone(),
            expected_mode: AccountMode::DelegatedUser,
            kind: MediaKind::Image,
            name: Some("diagram.png".into()),
            mime: "image/png".into(),
            bytes: png_bytes,
        })
        .await
        .unwrap();
    assert!(img_up.asset_id.as_str().starts_with("u.i."));
    let _sent_img = driver
        .send_message(SendMessageReq {
            idempotency_key: IdempotencyKey::new("idem-contract-img"),
            expected_sender: self_id.clone(),
            expected_mode: AccountMode::DelegatedUser,
            target: OutboundTarget::main_timeline(SPACE_ID),
            content: MessageContent::from_blocks(
                vec![ContentBlock::Attachment {
                    attachment: AttachmentRef {
                        asset_id: img_up.asset_id.clone(),
                        kind: MediaKind::Image,
                        downloadable: true,
                        name: Some("diagram.png".into()),
                        mime: Some("image/png".into()),
                        size_bytes: Some(img_up.size_bytes),
                        width: None,
                        height: None,
                        duration_ms: None,
                        is_voice_note: false,
                        transcript: None,
                        caption: None,
                    },
                }],
                ContentProvenance::default(),
            ),
            silent: false,
            suppress_link_previews: false,
        })
        .await
        .unwrap();

    let file_up = driver
        .upload_media(MediaUploadReq {
            expected_sender: self_id.clone(),
            expected_mode: AccountMode::DelegatedUser,
            kind: MediaKind::File,
            name: Some("spec.pdf".into()),
            mime: "application/pdf".into(),
            bytes: b"%PDF-1.7 synthetic".to_vec(),
        })
        .await
        .unwrap();
    assert!(file_up.asset_id.as_str().starts_with("u.f."));
    let _sent_file = driver
        .send_message(SendMessageReq {
            idempotency_key: IdempotencyKey::new("idem-contract-file"),
            expected_sender: self_id.clone(),
            expected_mode: AccountMode::DelegatedUser,
            target: OutboundTarget::main_timeline(SPACE_ID),
            content: MessageContent::from_blocks(
                vec![ContentBlock::Attachment {
                    attachment: AttachmentRef {
                        asset_id: file_up.asset_id.clone(),
                        kind: MediaKind::File,
                        downloadable: true,
                        name: Some("spec.pdf".into()),
                        mime: Some("application/pdf".into()),
                        size_bytes: Some(file_up.size_bytes),
                        width: None,
                        height: None,
                        duration_ms: None,
                        is_voice_note: false,
                        transcript: None,
                        caption: None,
                    },
                }],
                ContentProvenance::default(),
            ),
            silent: false,
            suppress_link_previews: false,
        })
        .await
        .unwrap();

    // 7. Edit, react add/remove, recall.
    driver
        .edit_message(EditMessageReq {
            idempotency_key: IdempotencyKey::new("idem-contract-edit"),
            expected_sender: self_id.clone(),
            expected_mode: AccountMode::DelegatedUser,
            target: sent_post.locator.clone(),
            content: MessageContent::plain("Updated status"),
        })
        .await
        .unwrap();
    let rx_rcpt = driver
        .mutate_reaction(ReactionReq {
            idempotency_key: IdempotencyKey::new("idem-contract-rx-add"),
            expected_sender: self_id.clone(),
            expected_mode: AccountMode::DelegatedUser,
            target: sent_text.locator.clone(),
            op: ReactionOp::Add,
            reaction: ReactionValue::Emoji { emoji: EmojiRef::unicode("👍") },
            reaction_id: None,
        })
        .await
        .unwrap();
    assert!(rx_rcpt.is_some());
    driver
        .mutate_reaction(ReactionReq {
            idempotency_key: IdempotencyKey::new("idem-contract-rx-rm"),
            expected_sender: self_id.clone(),
            expected_mode: AccountMode::DelegatedUser,
            target: sent_text.locator.clone(),
            op: ReactionOp::Remove,
            reaction: ReactionValue::Emoji { emoji: EmojiRef::unicode("👍") },
            reaction_id: rx_rcpt.map(|r| r.reaction_id),
        })
        .await
        .unwrap();
    driver
        .delete_message(DeleteMessageReq {
            idempotency_key: IdempotencyKey::new("idem-contract-recall"),
            expected_sender: self_id,
            expected_mode: AccountMode::DelegatedUser,
            target: sent_post.locator.clone(),
        })
        .await
        .unwrap();

    // 8. Re-verify EVERY recorded outbound RPC call directly against `#[serde(deny_unknown_fields)]`.
    let calls = gw.state.lock().await.rpc_calls.clone();
    let mut send_count = 0usize;
    let mut reply_count = 0usize;
    let mut edit_count = 0usize;
    let mut recall_count = 0usize;
    let mut reaction_count = 0usize;
    for (method, params) in calls {
        match method.as_str() {
            "messages.send" => {
                let parsed: StrictMessagesSend =
                    serde_json::from_value(params).expect("messages.send must pass deny_unknown_fields");
                assert!(parsed.idempotency_key.len() <= 64);
                assert_eq!(parsed.expected_sender.as_deref(), Some(ME));
                send_count += 1;
            }
            "messages.reply" => {
                let parsed: StrictMessagesReply =
                    serde_json::from_value(params).expect("messages.reply must pass deny_unknown_fields");
                assert_eq!(parsed.expected_sender.as_deref(), Some(ME));
                reply_count += 1;
            }
            "messages.edit" => {
                let parsed: StrictMessagesEdit =
                    serde_json::from_value(params).expect("messages.edit must pass deny_unknown_fields");
                assert_eq!(parsed.expected_sender.as_deref(), Some(ME));
                edit_count += 1;
            }
            "messages.recall" => {
                let _parsed: StrictMessagesRecall =
                    serde_json::from_value(params).expect("messages.recall must pass deny_unknown_fields");
                recall_count += 1;
            }
            "reactions.add" | "reactions.remove" => {
                let _parsed: StrictReactionParams =
                    serde_json::from_value(params).expect("reactions.* must pass deny_unknown_fields");
                reaction_count += 1;
            }
            _ => {}
        }
    }
    assert_eq!(send_count, 4);
    assert_eq!(reply_count, 3);
    assert_eq!(edit_count, 1);
    assert_eq!(recall_count, 1);
    assert_eq!(reaction_count, 2);

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn outbound_post_markdown_adapter_works_for_send_and_edit_with_and_without_mentions() {
    let dir = tempfile::tempdir().unwrap();
    let gw = MockGateway::start(GatewayState::full()).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);
    let hello = driver.hello().await.unwrap();
    let self_id = hello.self_principal.id.clone();

    // 1. Outbound send WITHOUT @: heading + table + fenced code block.
    let no_mention_content = MessageContent::from_blocks(
        vec![
            ContentBlock::Heading { level: 2, inlines: vec![InlineNode::text("巡检报告")] },
            ContentBlock::Paragraph {
                inlines: vec![InlineNode::text("| 节点 | 状态 |\n|---|---|\n| edge-1 | **正常** |")],
            },
            ContentBlock::CodeBlock {
                language: Some("markdown".into()),
                code: "# 保留井号\n| a | b |\n|---|---|".into(),
            },
        ],
        ContentProvenance::default(),
    );
    let sent_no_at = driver
        .send_message(SendMessageReq {
            idempotency_key: IdempotencyKey::new("idem-post-md-no-at"),
            expected_sender: self_id.clone(),
            expected_mode: AccountMode::DelegatedUser,
            target: OutboundTarget::main_timeline(SPACE_ID),
            content: no_mention_content,
            silent: false,
            suppress_link_previews: false,
        })
        .await
        .unwrap();

    // 2. Outbound send WITH @ inside heading + table.
    let with_mention_content = MessageContent::from_blocks(
        vec![
            ContentBlock::Heading {
                level: 3,
                inlines: vec![
                    InlineNode::text("待确认 "),
                    InlineNode::mention_user(PrincipalRef::human(PEER, "Bob"), false),
                ],
            },
            ContentBlock::Paragraph {
                inlines: vec![InlineNode::text("| 责任人 | 事项 |\n|---|---|\n| @Bob | 上线检查 |")],
            },
        ],
        ContentProvenance::default(),
    );
    let _sent_with_at = driver
        .send_message(SendMessageReq {
            idempotency_key: IdempotencyKey::new("idem-post-md-with-at"),
            expected_sender: self_id.clone(),
            expected_mode: AccountMode::DelegatedUser,
            target: OutboundTarget::main_timeline(SPACE_ID),
            content: with_mention_content,
            silent: false,
            suppress_link_previews: false,
        })
        .await
        .unwrap();

    // 3. Edit message ALSO goes through `render_outbound_content` adapter.
    driver
        .edit_message(EditMessageReq {
            idempotency_key: IdempotencyKey::new("idem-post-md-edit"),
            expected_sender: self_id,
            expected_mode: AccountMode::DelegatedUser,
            target: sent_no_at.locator.clone(),
            content: MessageContent::from_blocks(
                vec![
                    ContentBlock::Heading { level: 1, inlines: vec![InlineNode::text("已更新")] },
                    ContentBlock::Paragraph {
                        inlines: vec![InlineNode::text("| 节点 | 状态 |\n|---|---|\n| edge-1 | 已恢复 |")],
                    },
                ],
                ContentProvenance::default(),
            ),
        })
        .await
        .unwrap();

    let calls = gw.state.lock().await.rpc_calls.clone();
    let sends: Vec<StrictMessagesSend> = calls
        .iter()
        .filter(|(m, _)| m == "messages.send")
        .map(|(_, p)| serde_json::from_value(p.clone()).expect("StrictMessagesSend"))
        .collect();
    assert_eq!(sends.len(), 2);

    assert!(sends[0].mentions.is_empty());
    match &sends[0].content {
        common::StrictOutboundContent::Post { title, markdown, attachments } => {
            assert_eq!(title, &None);
            assert!(attachments.is_empty());
            assert_eq!(
                markdown,
                "**巡检报告**\n\n- 节点：edge-1；状态：**正常**\n\n```markdown\n# 保留井号\n| a | b |\n|---|---|\n```"
            );
        }
        other => panic!("expected Content::Post, got {other:?}"),
    }

    assert_eq!(sends[1].mentions.len(), 1);
    assert_eq!(sends[1].mentions[0].user, PEER);
    match &sends[1].content {
        common::StrictOutboundContent::Post { title, markdown, attachments } => {
            assert_eq!(title, &None);
            assert!(attachments.is_empty());
            assert_eq!(markdown, "**待确认 @Bob**\n\n- 责任人：@Bob；事项：上线检查");
        }
        other => panic!("expected Content::Post, got {other:?}"),
    }

    let edits: Vec<StrictMessagesEdit> = calls
        .iter()
        .filter(|(m, _)| m == "messages.edit")
        .map(|(_, p)| serde_json::from_value(p.clone()).expect("StrictMessagesEdit"))
        .collect();
    assert_eq!(edits.len(), 1);
    match &edits[0].content {
        common::StrictOutboundContent::Post { title, markdown, attachments } => {
            assert_eq!(title, &None);
            assert!(attachments.is_empty());
            assert_eq!(markdown, "**已更新**\n\n- 节点：edge-1；状态：已恢复");
        }
        other => panic!("expected Content::Post, got {other:?}"),
    }

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn history_thread_history_get_messages_spaces_members_and_org_directory_round_trip() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = GatewayState::full();
    // Seed 3 chats to verify `next_cursor` pagination under `im.v1`.
    state.chats.insert(
        "chat_alpha".to_string(),
        json!({ "id": "chat_alpha", "kind": "group", "name": "Alpha", "external": false }),
    );
    state.chats.insert(
        "chat_beta".to_string(),
        json!({ "id": "chat_beta", "kind": "group", "name": "Beta", "external": false }),
    );
    // Seed 5 chronological main messages + 3 thread messages.
    for i in 1..=5_i64 {
        let id = format!("720000000000000050{i}");
        state.messages.insert(
            id.clone(),
            json!({
                "id": id,
                "om": format!("om_hist_{i}"),
                "chat": SPACE_ID,
                "sender": { "id": PEER, "name": "Bob", "kind": "user" },
                "created_ms": 1_730_000_000_000_i64 + i * 1_000,
                "content": { "type": "text", "text": format!("hist msg {i}") }
            }),
        );
    }
    for i in 1..=3_i64 {
        let id = format!("720000000000000060{i}");
        state.messages.insert(
            id.clone(),
            json!({
                "id": id,
                "chat": SPACE_ID,
                "root": "7200000000000000501",
                "thread": "7200000000000000501",
                "sender": { "id": PEER, "name": "Bob", "kind": "user" },
                "created_ms": 1_730_000_010_000_i64 + i * 1_000,
                "content": { "type": "text", "text": format!("thread msg {i}") }
            }),
        );
    }
    // Add a resigned org person using real `openlark-protocol::org::PersonStatus`.
    state.org_people.insert(
        "u_former_300".to_string(),
        json!({
            "id": "u_former_300",
            "name": "Former Colleague",
            "kind": "user",
            "tenant_id": "acme",
            "status": { "resigned": true, "frozen": false, "guest": false, "registered": true }
        }),
    );

    let gw = MockGateway::start(state).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);
    let hello = driver.hello().await.unwrap();
    assert!(hello.capabilities.audience.spec().unwrap().can_list_spaces);

    // 1. `list_history` Asc pagination across `at_ms`/`at_direction` -> `after`.
    let p1 = driver
        .list_history(HistoryReq {
            space_id: SPACE_ID.into(),
            from_ms: TimestampMs::new(1_730_000_000_000),
            to_ms: TimestampMs::new(1_730_000_006_000),
            limit: 2,
            order: HistoryOrder::Asc,
            page_token: None,
        })
        .await
        .unwrap();
    assert_eq!(p1.messages.len(), 2);
    let tok1 = p1.next_page_token.expect("expected next cursor after page 1");
    let p2 = driver
        .list_history(HistoryReq {
            space_id: SPACE_ID.into(),
            from_ms: TimestampMs::new(1_730_000_000_000),
            to_ms: TimestampMs::new(1_730_000_006_000),
            limit: 2,
            order: HistoryOrder::Asc,
            page_token: Some(tok1),
        })
        .await
        .unwrap();
    assert_eq!(p2.messages.len(), 2);
    assert_ne!(p1.messages[0].locator.source_id, p2.messages[0].locator.source_id);

    // 2. `list_history` Desc pagination across `at_ms`/`at_direction: before` -> `before`.
    let d1 = driver
        .list_history(HistoryReq {
            space_id: SPACE_ID.into(),
            from_ms: TimestampMs::new(1_730_000_000_000),
            to_ms: TimestampMs::new(1_730_000_006_000),
            limit: 2,
            order: HistoryOrder::Desc,
            page_token: None,
        })
        .await
        .unwrap();
    assert_eq!(d1.messages.len(), 2);
    assert!(d1.messages[0].created_at > d1.messages[1].created_at);
    let dtok = d1.next_page_token.expect("expected prev cursor for Desc page 1");
    let d2 = driver
        .list_history(HistoryReq {
            space_id: SPACE_ID.into(),
            from_ms: TimestampMs::new(1_730_000_000_000),
            to_ms: TimestampMs::new(1_730_000_006_000),
            limit: 2,
            order: HistoryOrder::Desc,
            page_token: Some(dtok),
        })
        .await
        .unwrap();
    assert_eq!(d2.messages.len(), 2);

    // 3. `list_thread_messages` calls `messages.history` with `thread` (NEVER `messages.thread_history`).
    let th1 = driver
        .list_thread_messages(ThreadHistoryReq {
            space_id: SPACE_ID.into(),
            thread_id: ThreadId::from("7200000000000000501"),
            limit: 2,
            order: HistoryOrder::Asc,
            page_token: None,
        })
        .await
        .unwrap();
    assert_eq!(th1.messages.len(), 2);
    let th_tok = th1.next_page_token.expect("expected next thread cursor");
    let th2 = driver
        .list_thread_messages(ThreadHistoryReq {
            space_id: SPACE_ID.into(),
            thread_id: ThreadId::from("7200000000000000501"),
            limit: 2,
            order: HistoryOrder::Asc,
            page_token: Some(th_tok),
        })
        .await
        .unwrap();
    assert_eq!(th2.messages.len(), 1);
    assert!(th2.next_page_token.is_none());

    // 4. `get_messages` sends `{"message": ...}` ONLY (no `chat`).
    let got = driver
        .get_messages(GetMessagesReq { locators: vec![MessageLocator::from_source(SPACE_ID, "7200000000000000501")] })
        .await
        .unwrap();
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].as_ref().unwrap().locator.platform_id.as_ref().map(|p| p.as_str()), Some("om_hist_1"));

    // 5. `list_spaces` paginates via `next_cursor`.
    let sp1 = driver.list_spaces(SpaceListReq { page_token: None, limit: Some(2) }).await.unwrap();
    assert_eq!(sp1.spaces.len(), 2);
    let sp_tok = sp1.next_page_token.expect("expected chats.list next_cursor");
    let sp2 = driver.list_spaces(SpaceListReq { page_token: Some(sp_tok), limit: Some(2) }).await.unwrap();
    assert_eq!(sp2.spaces.len(), 1);
    assert!(sp2.next_page_token.is_none());

    // 6. `list_members` paginates via `next_cursor` and fails closed (`complete == false`) when `complete` is omitted!
    let mp1 = driver
        .list_members(MemberListReq { space_id: SPACE_ID.into(), page_token: None, limit: Some(2) })
        .await
        .unwrap();
    assert_eq!(mp1.members.len(), 2);
    assert!(!mp1.complete);
    let m_tok = mp1.next_page_token.expect("expected chats.members next_cursor");
    let mp2 = driver
        .list_members(MemberListReq { space_id: SPACE_ID.into(), page_token: Some(m_tok), limit: Some(2) })
        .await
        .unwrap();
    assert_eq!(mp2.members.len(), 1);
    assert!(mp2.complete);

    gw.state.lock().await.members_complete_override = Some(Some(true));
    let mp_mid_forced = driver
        .list_members(MemberListReq { space_id: SPACE_ID.into(), page_token: None, limit: Some(2) })
        .await
        .unwrap();
    assert!(mp_mid_forced.next_page_token.is_some());
    assert!(!mp_mid_forced.complete, "intermediate page carrying next_page_token MUST fail closed to complete=false");

    gw.state.lock().await.members_complete_override = Some(None);
    let mp_unknown = driver
        .list_members(MemberListReq { space_id: SPACE_ID.into(), page_token: None, limit: Some(10) })
        .await
        .unwrap();
    assert!(!mp_unknown.complete, "omitted complete field from gateway MUST fail closed to false");
    gw.state.lock().await.members_complete_override = None;

    // 7. `org.v1` directory calls pass strict `deny_unknown_fields` and map `PersonStatus.resigned`.
    let self_ctx = driver.directory_self_context().await.unwrap();
    assert_eq!(self_ctx.manager_chain.len(), 1);
    assert_eq!(self_ctx.direct_reports.len(), 1);

    let root_depts = driver
        .directory_list_departments(DepartmentListReq { parent_id: None, cursor: None, limit: 10 })
        .await
        .unwrap();
    assert!(!root_depts.departments.is_empty());
    let sub_depts = driver
        .directory_list_departments(DepartmentListReq {
            parent_id: Some(DepartmentId::from("dept_eng")),
            cursor: None,
            limit: 10,
        })
        .await
        .unwrap();
    assert_eq!(sub_depts.departments.len(), 2);
    assert_eq!(sub_depts.departments[0].parent_id.as_ref().map(|d| d.as_str()), Some("dept_eng"));

    let dept_members = driver
        .directory_list_department_members(DepartmentMembersReq {
            department_id: DepartmentId::from("dept_platform"),
            cursor: None,
            limit: 10,
        })
        .await
        .unwrap();
    assert_eq!(dept_members.people.len(), 2);

    let search_former =
        driver.directory_search_people(DirectorySearchReq { query: "Former".into(), limit: 10 }).await.unwrap();
    assert_eq!(search_former.people.len(), 1);

    // Real `openlark-protocol::org::PersonStatus.resigned` arrives on `people.batch` (not `people.search`).
    let lookup_former = driver
        .directory_lookup_people(DirectoryLookupReq { ids: vec![PrincipalId::from("u_former_300")] })
        .await
        .unwrap();
    assert_eq!(lookup_former.people.len(), 1);
    assert!(!lookup_former.people[0].active, "PersonStatus.resigned == true must map to active == false");

    // Verify all recorded RPC calls match strict schemas and zero `messages.thread_history` calls occurred.
    let calls = gw.state.lock().await.rpc_calls.clone();
    assert!(
        !calls.iter().any(|(m, _)| m == "messages.thread_history"),
        "list_thread_messages MUST call messages.history with thread, never nonexistent messages.thread_history"
    );
    for (method, params) in calls {
        match method.as_str() {
            "messages.history" => {
                let _: StrictMessagesHistory = serde_json::from_value(params).unwrap();
            }
            "messages.get" => {
                let _: StrictMessagesGet = serde_json::from_value(params).unwrap();
            }
            "reactions.list" => {
                let _: StrictReactionsList = serde_json::from_value(params).unwrap();
            }
            "people.get" => {
                let _: StrictPeopleGet = serde_json::from_value(params).unwrap();
            }
            "org.root" => {
                let _: StrictOrgRoot = serde_json::from_value(params).unwrap();
            }
            "org.department" => {
                let _: StrictOrgDepartment = serde_json::from_value(params).unwrap();
            }
            "org.report_line" => {
                let _: StrictUserParams = serde_json::from_value(params).unwrap();
            }
            "org.reports" => {
                let _: StrictOrgReports = serde_json::from_value(params).unwrap();
            }
            _ => {}
        }
    }

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn im_avatars_v1_chat_and_user_json_round_trip() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = GatewayState::full();
    state.chats.insert(
        "chat_avatar_1".to_string(),
        json!({
            "id": "chat_avatar_1",
            "oc": "oc_synthetic_avatar_1",
            "kind": "group",
            "name": "Design",
            "external": false,
            "member_count": 4,
            "bot_count": 1,
            "avatar_url": "https://s1-imfile.feishucdn.com/static-resource/v1/v3_synthetic_group~",
            "avatar_key": "v3_synthetic_group",
            "avatar_ref": "a.c.chat_avatar_1.djNfc3ludGhldGljX2dyb3Vw"
        }),
    );
    state.org_people.insert(
        "u_avatar_77".to_string(),
        json!({
            "id": "u_avatar_77",
            "name": "Dana",
            "kind": "user",
            "avatar_url": "https://s16-imfile-sg.feishucdn.com/static-resource/v1/v3_synthetic_user~",
            "avatar_key": "v3_synthetic_user",
            "avatar_ref": "a.u.u_avatar_77.djNfc3ludGhldGljX3VzZXI"
        }),
    );

    let gw = MockGateway::start(state).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);
    let _ = driver.hello().await.unwrap();

    let space = driver.get_space(&RemoteSpaceId::from("chat_avatar_1")).await.unwrap();
    assert_eq!(
        space.avatar_url.as_deref(),
        Some("https://s1-imfile.feishucdn.com/static-resource/v1/v3_synthetic_group~")
    );
    assert_eq!(space.avatar_asset_id.as_ref().map(AssetId::as_str), Some("a.c.chat_avatar_1.djNfc3ludGhldGljX2dyb3Vw"));
    // Gateway `member_count = 4` (humans) + `bot_count = 1` => total 5, humans 4, bots 1.
    assert_eq!(space.member_count, Some(5));
    assert_eq!(space.human_member_count, Some(4));
    assert_eq!(space.bot_member_count, Some(1));

    let lookup = driver
        .lookup_principals(ProfileLookupReq { principals: vec![PrincipalId::from("u_avatar_77")] })
        .await
        .unwrap();
    let user = lookup.principals[0].as_ref().expect("user hydrated");
    assert_eq!(
        user.avatar_url.as_deref(),
        Some("https://s16-imfile-sg.feishucdn.com/static-resource/v1/v3_synthetic_user~")
    );
    assert_eq!(user.avatar_asset_id.as_ref().map(AssetId::as_str), Some("a.u.u_avatar_77.djNfc3ludGhldGljX3VzZXI"));

    let _ = stop_tx.send(true);
}

#[test]
fn strict_openlark_protocol_mirrors_reject_all_legacy_broken_shapes() {
    // 1. Invalid `changes.subscribe` kind.
    assert!(
        serde_json::from_value::<StrictChangesSubscribe>(json!({
            "from_head": true,
            "kinds": ["message", "system_notice", "auth_state", "cursor_expired"]
        }))
        .is_err()
    );
    // 2. Top-level `text` / `uuid` on `messages.send`.
    assert!(
        serde_json::from_value::<StrictMessagesSend>(json!({
            "chat": "71001",
            "text": "hi",
            "idempotency_key": "k1",
            "uuid": "k1"
        }))
        .is_err()
    );
    // 3. `chat` / `reply_in_thread` / `quote_message` / `uuid` on `messages.reply`.
    assert!(
        serde_json::from_value::<StrictMessagesReply>(json!({
            "chat": "71001",
            "message": "72001",
            "reply_in_thread": true,
            "content": { "type": "text", "text": "hi" },
            "idempotency_key": "k2"
        }))
        .is_err()
    );
    // 4. `chat` on `messages.edit`, `messages.recall`, `messages.get`, `reactions.*`.
    assert!(
        serde_json::from_value::<StrictMessagesEdit>(json!({
            "chat": "71001",
            "message": "72001",
            "content": { "type": "text", "text": "hi" }
        }))
        .is_err()
    );
    assert!(
        serde_json::from_value::<StrictMessagesRecall>(json!({
            "chat": "71001",
            "message": "72001"
        }))
        .is_err()
    );
    assert!(
        serde_json::from_value::<StrictMessagesGet>(json!({
            "chat": "71001",
            "message": "72001"
        }))
        .is_err()
    );
    assert!(
        serde_json::from_value::<StrictReactionParams>(json!({
            "chat": "71001",
            "message": "72001",
            "emoji": "THUMBSUP",
            "reaction_id": "rx_1"
        }))
        .is_err()
    );
    // 5. `after_ms` / `before_ms` / `cursor` on `messages.history`.
    assert!(
        serde_json::from_value::<StrictMessagesHistory>(json!({
            "chat": "71001",
            "after_ms": 1,
            "before_ms": 2,
            "cursor": "c1"
        }))
        .is_err()
    );
    // 6. `reference` on `people.get` / `org.*` and `limit` on `org.root`.
    assert!(serde_json::from_value::<StrictPeopleGet>(json!({ "reference": "u1" })).is_err());
    assert!(serde_json::from_value::<StrictOrgRoot>(json!({ "limit": 10 })).is_err());
    assert!(serde_json::from_value::<StrictOrgDepartment>(json!({ "reference": "d1" })).is_err());
    assert!(serde_json::from_value::<StrictUserParams>(json!({ "reference": "u1" })).is_err());
    assert!(serde_json::from_value::<StrictOrgReports>(json!({ "reference": "u1" })).is_err());
}

#[tokio::test]
async fn gateway_error_mapping_preserves_lark_code_and_real_error_codes() {
    let dir = tempfile::tempdir().unwrap();
    let gw = MockGateway::start(GatewayState::full()).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);
    let hello = driver.hello().await.unwrap();
    let self_id = hello.self_principal.id.clone();

    let send_one = |key: &str| {
        let driver = driver.clone();
        let self_id = self_id.clone();
        let key = key.to_string();
        async move {
            driver
                .send_message(SendMessageReq {
                    idempotency_key: IdempotencyKey::new(key),
                    expected_sender: self_id,
                    expected_mode: AccountMode::DelegatedUser,
                    target: OutboundTarget::main_timeline(SPACE_ID),
                    content: MessageContent::plain("probe"),
                    silent: false,
                    suppress_link_previews: false,
                })
                .await
        }
    };

    // 1. `upstream` + `lark_code: 230011` -> MessageNotFound.
    gw.state.lock().await.send_faults.push_back(GatewayFault {
        code: "upstream".into(),
        lark_code: Some(230_011),
        ..GatewayFault::default()
    });
    let e_withdrawn = send_one("idem-err-230011").await.unwrap_err();
    assert_eq!(e_withdrawn.code, ChannelErrorCode::MessageNotFound);

    // 2. `upstream` + Lark rate-limit `lark_code: 230049` -> RateLimited.
    gw.state.lock().await.send_faults.push_back(GatewayFault {
        code: "upstream".into(),
        lark_code: Some(230_049),
        ..GatewayFault::default()
    });
    let e_rl = send_one("idem-err-230049").await.unwrap_err();
    assert_eq!(e_rl.code, ChannelErrorCode::RateLimited);

    // 3. `forbidden` -> TargetForbidden (distinct from `scope`).
    gw.state.lock().await.send_faults.push_back(GatewayFault { code: "forbidden".into(), ..GatewayFault::default() });
    let e_forb = send_one("idem-err-forbidden").await.unwrap_err();
    assert_eq!(e_forb.code, ChannelErrorCode::TargetForbidden);

    // 4. `scope` on `messages.send` -> PermissionDenied with `scope_code == "messages.send"`.
    gw.state.lock().await.send_faults.push_back(GatewayFault { code: "scope".into(), ..GatewayFault::default() });
    let e_scope = send_one("idem-err-scope").await.unwrap_err();
    assert_eq!(e_scope.code, ChannelErrorCode::PermissionDenied);
    assert_eq!(e_scope.detail, ErrorDetail::MissingScope { scope_code: "messages.send".into() });

    // 5. `conflict` -> IdempotencyConflict.
    gw.state.lock().await.send_faults.push_back(GatewayFault { code: "conflict".into(), ..GatewayFault::default() });
    let e_conflict = send_one("idem-err-conflict").await.unwrap_err();
    assert_eq!(e_conflict.code, ChannelErrorCode::IdempotencyConflict);

    // 6. `unsupported` -> CapabilityUnsupported.
    gw.state.lock().await.send_faults.push_back(GatewayFault { code: "unsupported".into(), ..GatewayFault::default() });
    let e_unsup = send_one("idem-err-unsupported").await.unwrap_err();
    assert_eq!(e_unsup.code, ChannelErrorCode::CapabilityUnsupported);

    // 7. `people.batch` returning real `"scope"` populates `missing_scopes` cleanly.
    gw.state
        .lock()
        .await
        .people_batch_faults
        .push_back(GatewayFault { code: "scope".into(), ..GatewayFault::default() });
    let lookup =
        driver.lookup_principals(ProfileLookupReq { principals: vec![PrincipalId::from(PEER)] }).await.unwrap();
    assert_eq!(lookup.missing_scopes.len(), 1);
    assert_eq!(lookup.missing_scopes[0].scope_code, "people.read");

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn personal_account_with_org_v1_and_people_read_classifies_unknown_not_enterprise() {
    let dir = tempfile::tempdir().unwrap();
    let gw = MockGateway::start(GatewayState::personal()).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);

    let hello = driver.hello().await.unwrap();
    assert_eq!(hello.tenant.kind, TenantKind::Unknown);
    assert!(hello.tenant.name.is_none());
    assert!(hello.tenant.tenant_key.is_none());
    assert!(hello.self_org_profile.is_none());
    assert!(!hello.capabilities.directory.is_usable());

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn outbound_mentions_omit_name_so_unnamed_or_stale_display_name_succeeds() {
    let dir = tempfile::tempdir().unwrap();
    let gw = MockGateway::start(GatewayState::full()).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);
    let hello = driver.hello().await.unwrap();
    let self_id = hello.self_principal.id.clone();

    // Case 1: mention with `display_name: None` (unresolved sender) must NOT send `@<raw_id>` or `name`.
    let unnamed = PrincipalRef {
        id: PrincipalId::from(PEER),
        kind: steve_channel_api::PrincipalKind::Human,
        display_name: None,
        avatar_url: None,
        avatar_asset_id: None,
        cross_app_keys: Vec::new(),
        is_external: false,
        name_source: None,
    };
    let content_unnamed = MessageContent::from_blocks(
        vec![ContentBlock::Paragraph {
            inlines: vec![InlineNode::text("Ping "), InlineNode::mention_user(unnamed, false)],
        }],
        ContentProvenance::default(),
    );
    driver
        .send_message(SendMessageReq {
            idempotency_key: IdempotencyKey::new("idem-s1-unnamed"),
            expected_sender: self_id.clone(),
            expected_mode: AccountMode::DelegatedUser,
            target: OutboundTarget::main_timeline(SPACE_ID),
            content: content_unnamed,
            silent: false,
            suppress_link_previews: false,
        })
        .await
        .expect("mention without display_name must pass strict gateway mention validation");

    // Case 2: mention with stale `display_name` ("Old Bob") must NOT fail gateway's canonical-name check.
    let stale = PrincipalRef::human(PEER, "Old Bob");
    let content_stale = MessageContent::from_blocks(
        vec![ContentBlock::Paragraph {
            inlines: vec![InlineNode::text("Hi "), InlineNode::mention_user(stale, false)],
        }],
        ContentProvenance::default(),
    );
    driver
        .send_message(SendMessageReq {
            idempotency_key: IdempotencyKey::new("idem-s1-stale"),
            expected_sender: self_id,
            expected_mode: AccountMode::DelegatedUser,
            target: OutboundTarget::main_timeline(SPACE_ID),
            content: content_stale,
            silent: false,
            suppress_link_previews: false,
        })
        .await
        .expect("mention with stale display_name must succeed when Mention.name is omitted");

    let calls = gw.state.lock().await.rpc_calls.clone();
    let send_calls: Vec<StrictMessagesSend> = calls
        .into_iter()
        .filter(|(m, _)| m == "messages.send")
        .map(|(_, p)| serde_json::from_value(p).unwrap())
        .collect();
    assert_eq!(send_calls.len(), 2);
    for req in &send_calls {
        assert_eq!(req.mentions.len(), 1);
        assert_eq!(req.mentions[0].user, PEER);
        assert_eq!(req.mentions[0].name, None, "wire Mention.name must be omitted so gateway resolves canonical name");
    }
    if let common::StrictOutboundContent::Text { text } = &send_calls[0].content {
        assert!(!text.contains(PEER), "unnamed mention must not leak raw user id into text: {text}");
    } else {
        panic!("expected text content");
    }

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn system_notice_classification_uses_only_system_type_not_text_keywords() {
    let dir = tempfile::tempdir().unwrap();
    let gw = MockGateway::start(GatewayState::full()).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);
    let _ = driver.hello().await.unwrap();
    let (_sub, mut rx) = driver.subscribe(SubscribeReq { from: SubscribeFrom::Now }).await.unwrap();

    {
        let mut st = gw.state.lock().await;
        // Keyword-laden text with unknown `system_type: 999` MUST classify as `Other`, never via keywords.
        st.broadcast_change(json!({
            "kind": "message",
            "op": "upsert",
            "chat": SPACE_ID,
            "at_ms": 1_730_000_070_000_i64,
            "message": {
                "id": "7200000000000000901",
                "chat": SPACE_ID,
                "sender": { "id": "0", "kind": "system" },
                "created_ms": 1_730_000_070_000_i64,
                "content": {
                    "type": "system",
                    "text": "Ada renamed the group, invited Bob, pinned an announcement, and ended a call",
                    "system_type": 999
                }
            }
        }));
        // Structured `system_type: 1` classifies deterministically as `SpaceRenamed` regardless of text.
        st.broadcast_change(json!({
            "kind": "message",
            "op": "upsert",
            "chat": SPACE_ID,
            "at_ms": 1_730_000_071_000_i64,
            "message": {
                "id": "7200000000000000902",
                "chat": SPACE_ID,
                "sender": { "id": "0", "kind": "system" },
                "created_ms": 1_730_000_071_000_i64,
                "content": {
                    "type": "system",
                    "text": "Updated",
                    "system_type": 1
                }
            }
        }));
    }

    let ev1 = next_event(&mut rx, |e| matches!(e, InboundEvent::SystemNotice(_))).await;
    let InboundEvent::SystemNotice(n1) = ev1 else { unreachable!() };
    assert_eq!(n1.notice_kind, SystemNoticeKind::Other);

    let ev2 = next_event(&mut rx, |e| matches!(e, InboundEvent::SystemNotice(_))).await;
    let InboundEvent::SystemNotice(n2) = ev2 else { unreachable!() };
    assert_eq!(n2.notice_kind, SystemNoticeKind::SpaceRenamed);

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn download_media_rejects_path_traversal_and_special_segments_before_http() {
    let dir = tempfile::tempdir().unwrap();
    let gw = MockGateway::start(GatewayState::full()).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);
    let _ = driver.hello().await.unwrap();

    for bad in ["../healthz", "..", ".", "a/b", "a\\b", "a?x=1", "a#frag", "a%2fb", "a.c.../../etc"] {
        let err = driver
            .download_media(MediaDownloadReq {
                locator: MessageLocator::from_source(SPACE_ID, "om_1"),
                asset_id: AssetId::from(bad),
                max_bytes: 1024 * 1024,
            })
            .await
            .unwrap_err();
        assert_eq!(err.code, ChannelErrorCode::InvalidRequest, "expected InvalidRequest for `{bad}`");
    }
    assert!(
        gw.state.lock().await.media_get_requests.is_empty(),
        "unsafe media asset_ids must be rejected before issuing any HTTP GET request"
    );

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn upload_media_works_with_messages_send_without_messages_read_and_maps_http_statuses() {
    use axum::http::StatusCode;

    let dir = tempfile::tempdir().unwrap();
    let mut state = GatewayState::minimal();
    state.features = vec!["im.v1".into(), "media.v1".into()];
    // Upload-only credential: `messages.send` ONLY, NO `messages.read`!
    state.scopes = vec!["messages.send".into()];
    state.write_mode = Some("open".into());
    let gw = MockGateway::start(state).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);

    let hello = driver.hello().await.unwrap();
    let att_spec =
        hello.capabilities.attachments.spec().expect("upload-only credential must expose degraded attachments");
    assert!(att_spec.readable_kinds.is_empty());
    assert!(att_spec.writable_kinds.contains(&MediaKind::Image));
    assert!(att_spec.writable_kinds.contains(&MediaKind::File));

    let self_id = hello.self_principal.id.clone();
    // 1. Upload succeeds with `messages.send` alone!
    let uploaded = driver
        .upload_media(MediaUploadReq {
            expected_sender: self_id.clone(),
            expected_mode: AccountMode::DelegatedUser,
            kind: MediaKind::Image,
            name: Some("chart.png".into()),
            mime: "image/png".into(),
            bytes: b"\x89PNG\r\n\x1a\ndata".to_vec(),
        })
        .await
        .expect("upload must succeed without messages.read");
    assert!(uploaded.asset_id.as_str().starts_with("u.i."));

    // 2. Non-avatar download remains rejected because `readable_kinds` is empty.
    let dl_err = driver
        .download_media(MediaDownloadReq {
            locator: MessageLocator::from_source(SPACE_ID, "om_1"),
            asset_id: AssetId::from("m.chat_eng_1.om_1.img_1"),
            max_bytes: 1024 * 1024,
        })
        .await
        .unwrap_err();
    assert_eq!(dl_err.code, ChannelErrorCode::CapabilityUnsupported);

    // 3. Empty upload payload fails fast with AttachmentInvalid.
    let empty_err = driver
        .upload_media(MediaUploadReq {
            expected_sender: self_id.clone(),
            expected_mode: AccountMode::DelegatedUser,
            kind: MediaKind::File,
            name: Some("empty.txt".into()),
            mime: "text/plain".into(),
            bytes: Vec::new(),
        })
        .await
        .unwrap_err();
    assert_eq!(empty_err.code, ChannelErrorCode::AttachmentInvalid);

    // 4. HTTP error statuses from `PUT /v0/uploads` map faithfully.
    let cases = [
        (StatusCode::BAD_REQUEST, None, ChannelErrorCode::AttachmentInvalid),
        (StatusCode::UNAUTHORIZED, None, ChannelErrorCode::AuthRevoked),
        (StatusCode::FORBIDDEN, None, ChannelErrorCode::PermissionDenied),
        (StatusCode::PAYLOAD_TOO_LARGE, None, ChannelErrorCode::ContentTooLarge),
        (StatusCode::TOO_MANY_REQUESTS, Some(7), ChannelErrorCode::RateLimited),
        (StatusCode::NOT_IMPLEMENTED, None, ChannelErrorCode::CapabilityUnsupported),
        (StatusCode::SERVICE_UNAVAILABLE, None, ChannelErrorCode::AuthExpired),
        (StatusCode::BAD_GATEWAY, None, ChannelErrorCode::UpstreamUnavailable),
    ];
    for (status, retry_after, expected_code) in cases {
        gw.state.lock().await.upload_faults.push_back(UploadFault {
            status,
            retry_after_secs: retry_after,
            body: json!({ "error": { "code": -32000, "message": "fault" } }),
        });
        let err = driver
            .upload_media(MediaUploadReq {
                expected_sender: self_id.clone(),
                expected_mode: AccountMode::DelegatedUser,
                kind: MediaKind::File,
                name: Some("doc.txt".into()),
                mime: "text/plain".into(),
                bytes: b"hello".to_vec(),
            })
            .await
            .unwrap_err();
        assert_eq!(err.code, expected_code, "HTTP {status} must map to {expected_code:?}");
        if let Some(secs) = retry_after {
            assert_eq!(err.detail, ErrorDetail::RateLimited { retry_after_ms: Some(secs * 1_000) });
        }
    }

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn org_department_pagination_preserves_gateway_cursor_across_oversized_pages() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = GatewayState::full();

    // Gateway returns 3 items for `limit = 2` on page 1 PLUS `cursor: Some("gw_p2")`, then 2 more on page 2.
    let p1_members = vec![
        json!({ "id": "u_m1", "name": "M1", "kind": "user", "tenant_id": "acme" }),
        json!({ "id": "u_m2", "name": "M2", "kind": "user", "tenant_id": "acme" }),
        json!({ "id": "u_m3", "name": "M3", "kind": "user", "tenant_id": "acme" }),
    ];
    let p2_members = vec![
        json!({ "id": "u_m4", "name": "M4", "kind": "user", "tenant_id": "acme" }),
        json!({ "id": "u_m5", "name": "M5", "kind": "user", "tenant_id": "acme" }),
    ];
    let p1_subs = vec![
        json!({ "id": "d_s1", "name": "S1", "parent": "dept_big" }),
        json!({ "id": "d_s2", "name": "S2", "parent": "dept_big" }),
        json!({ "id": "d_s3", "name": "S3", "parent": "dept_big" }),
    ];
    let p2_subs = vec![
        json!({ "id": "d_s4", "name": "S4", "parent": "dept_big" }),
        json!({ "id": "d_s5", "name": "S5", "parent": "dept_big" }),
    ];
    state.org_dept_pages.insert(
        ("dept_big".into(), None),
        OrgDeptPageFixture { sub_departments: p1_subs, members: p1_members, cursor: Some("gw_p2".into()) },
    );
    state.org_dept_pages.insert(
        ("dept_big".into(), Some("gw_p2".into())),
        OrgDeptPageFixture { sub_departments: p2_subs, members: p2_members, cursor: None },
    );

    let gw = MockGateway::start(state).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);
    let _ = driver.hello().await.unwrap();

    // 1. Drain all 5 members with limit = 2 (no dropped page-2 members, no duplicates).
    let mut got_members = Vec::new();
    let mut cursor = None;
    loop {
        let page = driver
            .directory_list_department_members(DepartmentMembersReq {
                department_id: DepartmentId::from("dept_big"),
                cursor: cursor.clone(),
                limit: 2,
            })
            .await
            .unwrap();
        assert!(page.people.len() <= 2);
        got_members.extend(page.people.into_iter().map(|p| p.principal.id.as_str().to_string()));
        if !page.has_more {
            assert!(page.next_cursor.is_none());
            break;
        }
        cursor = page.next_cursor;
        assert!(cursor.is_some());
    }
    assert_eq!(got_members, vec!["u_m1", "u_m2", "u_m3", "u_m4", "u_m5"]);

    // 2. Drain all 5 sub-departments with limit = 2.
    let mut got_subs = Vec::new();
    let mut dcursor = None;
    loop {
        let page = driver
            .directory_list_departments(DepartmentListReq {
                parent_id: Some(DepartmentId::from("dept_big")),
                cursor: dcursor.clone(),
                limit: 2,
            })
            .await
            .unwrap();
        assert!(page.departments.len() <= 2);
        got_subs.extend(page.departments.into_iter().map(|d| d.id.as_str().to_string()));
        if !page.has_more {
            assert!(page.next_cursor.is_none());
            break;
        }
        dcursor = page.next_cursor;
        assert!(dcursor.is_some());
    }
    assert_eq!(got_subs, vec!["d_s1", "d_s2", "d_s3", "d_s4", "d_s5"]);

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn without_outbound_rich_v1_disables_thread_quote_and_omits_edit_expected_sender() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = GatewayState::full();
    state.features.retain(|f| f != "outbound_rich.v1");
    let gw = MockGateway::start(state).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);

    let hello = driver.hello().await.unwrap();
    assert!(!hello.capabilities.reply_quote.spec().unwrap().supports_quote_inside_thread);
    let self_id = hello.self_principal.id.clone();

    // Send base message and start thread.
    let base = driver
        .send_message(SendMessageReq {
            idempotency_key: IdempotencyKey::new("idem-s6-base"),
            expected_sender: self_id.clone(),
            expected_mode: AccountMode::DelegatedUser,
            target: OutboundTarget::main_timeline(SPACE_ID),
            content: MessageContent::plain("base"),
            silent: false,
            suppress_link_previews: false,
        })
        .await
        .unwrap();

    // 1. Replying into an existing thread without `reply_to` uses `message` + `in_thread: true` (NO `thread`).
    let _in_thread = driver
        .send_message(SendMessageReq {
            idempotency_key: IdempotencyKey::new("idem-s6-thread"),
            expected_sender: self_id.clone(),
            expected_mode: AccountMode::DelegatedUser,
            target: OutboundTarget {
                space_id: SPACE_ID.into(),
                thread: ThreadTarget::Existing {
                    thread_id: ThreadId::from(base.locator.source_id.as_ref().unwrap().as_str()),
                },
                reply_to: None,
                broadcast_to_space: false,
            },
            content: MessageContent::plain("legacy thread reply"),
            silent: false,
            suppress_link_previews: false,
        })
        .await
        .expect("Existing thread reply without reply_to must work without outbound_rich.v1");

    // 2. Orthogonal quote inside thread is rejected honestly with CapabilityUnsupported.
    let err_quote = driver
        .send_message(SendMessageReq {
            idempotency_key: IdempotencyKey::new("idem-s6-thread-quote"),
            expected_sender: self_id.clone(),
            expected_mode: AccountMode::DelegatedUser,
            target: OutboundTarget {
                space_id: SPACE_ID.into(),
                thread: ThreadTarget::Existing {
                    thread_id: ThreadId::from(base.locator.source_id.as_ref().unwrap().as_str()),
                },
                reply_to: Some(base.locator.clone()),
                broadcast_to_space: false,
            },
            content: MessageContent::plain("unsupported quote in thread"),
            silent: false,
            suppress_link_previews: false,
        })
        .await
        .unwrap_err();
    assert_eq!(err_quote.code, ChannelErrorCode::CapabilityUnsupported);

    // 3. `messages.edit` omits `expected_sender` when `outbound_rich.v1` is absent.
    driver
        .edit_message(EditMessageReq {
            idempotency_key: IdempotencyKey::new("idem-s6-edit"),
            expected_sender: self_id,
            expected_mode: AccountMode::DelegatedUser,
            target: base.locator,
            content: MessageContent::plain("edited without expected_sender"),
        })
        .await
        .expect("messages.edit must omit expected_sender when outbound_rich.v1 is absent");

    let calls = gw.state.lock().await.rpc_calls.clone();
    let edit_call = calls.iter().find(|(m, _)| m == "messages.edit").expect("messages.edit recorded");
    assert!(edit_call.1.get("expected_sender").is_none());

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn capability_gap_reasons_distinguish_missing_scope_from_platform_unsupported() {
    use steve_channel_api::CapabilityGapReason;

    // Case 1: `threads.v1` + `edit.v1` + `recall.v1` present, `messages.read` present,
    // `messages.send` & `messages.recall` absent -> MissingPermission on editing/deletion.
    {
        let dir = tempfile::tempdir().unwrap();
        let mut state = GatewayState::full();
        state.scopes.retain(|s| s != "messages.send" && s != "messages.recall");
        let gw = MockGateway::start(state).await;
        let (stop_tx, stop_rx) = watch::channel(false);
        let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);
        let hello = driver.hello().await.unwrap();

        assert!(hello.capabilities.threads.is_usable());
        assert_eq!(
            hello.capabilities.editing.gap_reason(),
            Some(&CapabilityGapReason::MissingPermission { scope_code: "messages.send".into() })
        );
        assert_eq!(
            hello.capabilities.deletion.gap_reason(),
            Some(&CapabilityGapReason::MissingPermission { scope_code: "messages.recall".into() })
        );
        let _ = stop_tx.send(true);
    }

    // Case 2: `threads.v1` present, `messages.read` absent -> MissingPermission("messages.read").
    {
        let dir = tempfile::tempdir().unwrap();
        let mut state = GatewayState::full();
        state.scopes.retain(|s| s != "messages.read");
        let gw = MockGateway::start(state).await;
        let (stop_tx, stop_rx) = watch::channel(false);
        let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);
        let hello = driver.hello().await.unwrap();

        assert!(!hello.capabilities.threads.is_usable());
        assert_eq!(
            hello.capabilities.threads.gap_reason(),
            Some(&CapabilityGapReason::MissingPermission { scope_code: "messages.read".into() })
        );
        let _ = stop_tx.send(true);
    }

    // Case 3: `threads.v1` absent -> PlatformUnsupported even when `messages.read` is present.
    {
        let dir = tempfile::tempdir().unwrap();
        let mut state = GatewayState::full();
        state.features.retain(|f| f != "threads.v1");
        let gw = MockGateway::start(state).await;
        let (stop_tx, stop_rx) = watch::channel(false);
        let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);
        let hello = driver.hello().await.unwrap();

        assert!(!hello.capabilities.threads.is_usable());
        assert_eq!(hello.capabilities.threads.gap_reason(), Some(&CapabilityGapReason::PlatformUnsupported));
        let _ = stop_tx.send(true);
    }
}

#[tokio::test]
async fn org_department_pagination_survives_shrinking_limit_mid_slice() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = GatewayState::full();
    state.org_dept_strict_refetch = true;

    let p1_members = vec![
        json!({ "id": "u_s1", "name": "S1", "kind": "user", "tenant_id": "acme" }),
        json!({ "id": "u_s2", "name": "S2", "kind": "user", "tenant_id": "acme" }),
        json!({ "id": "u_s3", "name": "S3", "kind": "user", "tenant_id": "acme" }),
        json!({ "id": "u_s4", "name": "S4", "kind": "user", "tenant_id": "acme" }),
        json!({ "id": "u_s5", "name": "S5", "kind": "user", "tenant_id": "acme" }),
    ];
    let p2_members = vec![
        json!({ "id": "u_s6", "name": "S6", "kind": "user", "tenant_id": "acme" }),
        json!({ "id": "u_s7", "name": "S7", "kind": "user", "tenant_id": "acme" }),
    ];
    state.org_dept_pages.insert(
        ("dept_shrink".into(), None),
        OrgDeptPageFixture { sub_departments: Vec::new(), members: p1_members, cursor: Some("gw_next_2".into()) },
    );
    state.org_dept_pages.insert(
        ("dept_shrink".into(), Some("gw_next_2".into())),
        OrgDeptPageFixture { sub_departments: Vec::new(), members: p2_members, cursor: None },
    );

    let gw = MockGateway::start(state).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);
    let _ = driver.hello().await.unwrap();

    // Start with limit = 3 (gateway returns 5 items -> PageSlice at offset=3, min_fetch=5),
    // then shrink req.limit = 1 on every subsequent call against a strict-truncating gateway.
    let mut got = Vec::new();
    let mut cursor = None;
    let mut first = true;
    loop {
        let req_limit = if first { 3 } else { 1 };
        first = false;
        let page = driver
            .directory_list_department_members(DepartmentMembersReq {
                department_id: DepartmentId::from("dept_shrink"),
                cursor: cursor.clone(),
                limit: req_limit,
            })
            .await
            .unwrap();
        assert!(page.people.len() <= req_limit as usize);
        got.extend(page.people.into_iter().map(|p| p.principal.id.as_str().to_string()));
        if !page.has_more {
            assert!(page.next_cursor.is_none());
            break;
        }
        cursor = page.next_cursor;
    }
    assert_eq!(got, vec!["u_s1", "u_s2", "u_s3", "u_s4", "u_s5", "u_s6", "u_s7"]);

    // Verify re-fetches of the first gateway page requested limit = 5 (never 1).
    let refetch_limits: Vec<u64> = gw
        .state
        .lock()
        .await
        .rpc_calls
        .iter()
        .filter(|(m, p)| m == "org.department" && p.get("cursor").is_none())
        .filter_map(|(_, p)| p.get("limit").and_then(|v| v.as_u64()))
        .collect();
    assert_eq!(refetch_limits, vec![3, 5, 5]);

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn directory_filters_cross_tenant_records_for_b9_isolation() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = GatewayState::full();
    let foreign = json!({
        "id": "u_foreign_999",
        "name": "Foreign Contact",
        "kind": "user",
        "tenant_id": "other_corp",
        "status": { "resigned": false, "frozen": false, "guest": false, "registered": true }
    });
    state.org_people.insert("u_foreign_999".into(), foreign.clone());
    state.org_managers.insert("u_foreign_999".into(), ME.into());
    state.org_dept_members.get_mut("dept_platform").unwrap().push(foreign);

    let gw = MockGateway::start(state).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);
    let hello = driver.hello().await.unwrap();
    let expected_tk = hello.tenant.tenant_key.clone();
    assert!(expected_tk.is_some());

    let self_ctx = driver.directory_self_context().await.unwrap();
    assert!(
        self_ctx
            .direct_reports
            .iter()
            .all(|p| p.principal.id.as_str() != "u_foreign_999" && p.tenant_key == expected_tk),
        "directory_self_context must exclude cross-tenant direct reports"
    );

    let lookup = driver
        .directory_lookup_people(DirectoryLookupReq {
            ids: vec![PrincipalId::from(PEER), PrincipalId::from("u_foreign_999")],
        })
        .await
        .unwrap();
    assert_eq!(lookup.people.len(), 1);
    assert_eq!(lookup.people[0].principal.id.as_str(), PEER);
    assert_eq!(lookup.people[0].tenant_key, expected_tk);
    assert_eq!(lookup.not_found, vec![PrincipalId::from("u_foreign_999")]);

    let dept_members = driver
        .directory_list_department_members(DepartmentMembersReq {
            department_id: DepartmentId::from("dept_platform"),
            cursor: None,
            limit: 10,
        })
        .await
        .unwrap();
    assert!(
        dept_members.people.iter().all(|p| p.principal.id.as_str() != "u_foreign_999" && p.tenant_key == expected_tk)
    );

    let search =
        driver.directory_search_people(DirectorySearchReq { query: "Foreign".into(), limit: 10 }).await.unwrap();
    assert!(search.people.is_empty(), "directory_search_people must exclude cross-tenant hits");

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn search_messages_filters_system_hits_with_and_without_hydration() {
    let dir = tempfile::tempdir().unwrap();
    let gw = MockGateway::start(GatewayState::full()).await;
    {
        let mut st = gw.state.lock().await;
        st.messages.insert(
            "7200000000000000301".to_string(),
            json!({
                "id": "7200000000000000301",
                "chat": SPACE_ID,
                "sender": { "id": "0", "name": "系统消息" },
                "created_ms": 1_730_000_050_000_i64,
                "content": {
                    "type": "other",
                    "lark_type": "system",
                    "text": "system hit needle",
                    "summary": "[system message]"
                }
            }),
        );
        st.messages.insert(
            "7200000000000000302".to_string(),
            json!({
                "id": "7200000000000000302",
                "chat": SPACE_ID,
                "sender": { "id": PEER, "kind": "user", "name": "Peer User" },
                "created_ms": 1_730_000_051_000_i64,
                "content": {
                    "type": "text",
                    "text": "human hit needle"
                }
            }),
        );
    }

    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);
    let _hello = driver.hello().await.unwrap();

    let req = || steve_channel_api::SearchReq {
        query: "hit needle".into(),
        space_id: Some(SPACE_ID.into()),
        sender: None,
        from_ms: None,
        to_ms: None,
        limit: 10,
        page_token: None,
    };

    // 1. With hydration succeeding, `messages.get` + `is_system_message` filters the system hit.
    let hydrated = driver.search_messages(req()).await.unwrap();
    assert_eq!(hydrated.messages.len(), 1, "{hydrated:?}");
    assert_eq!(hydrated.messages[0].locator.source_id.as_ref().map(|id| id.as_str()), Some("7200000000000000302"));

    // 2. When `messages.get` hydration fails for both hits, the fallback must still drop `sender == "0"`.
    {
        let mut st = gw.state.lock().await;
        let transient_err =
            || GatewayFault { code: "upstream_unavailable".into(), retry_after_ms: None, lark_code: None, field: None };
        st.messages_get_faults.push_back(transient_err());
        st.messages_get_faults.push_back(transient_err());
    }
    let fallback = driver.search_messages(req()).await.unwrap();
    assert_eq!(fallback.messages.len(), 1, "{fallback:?}");
    assert_eq!(fallback.messages[0].locator.source_id.as_ref().map(|id| id.as_str()), Some("7200000000000000302"));
    assert_eq!(fallback.messages[0].sender.id.as_str(), PEER);

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn reaction_fallback_hydrates_owner_ok_and_diff_removals_and_recovers_missing_chat() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = GatewayState::minimal();
    // Pre-`reactions_events.v1` gateway + cold reaction cache scenario (`im.v1` + `messages.read` only).
    state.features.push("im.v1".to_string());
    state.scopes = vec!["chats.read".to_string(), "messages.read".to_string()];
    state.messages.insert(
        "7200000000000000601".to_string(),
        json!({
            "id": "7200000000000000601",
            "chat": SPACE_ID,
            "sender": { "id": PEER, "name": "Bob", "kind": "user" },
            "created_ms": 1_730_000_010_000_i64,
            "content": { "type": "text", "text": "status check?" },
        }),
    );
    state.reactions.insert(
        "7200000000000000601".to_string(),
        vec![json!({
            "emoji": "OK",
            "count": 1,
            "users": [ME],
            "mine": true,
            "updated_ms": 1_730_000_020_000_i64,
            "actors": [{
                "user": { "id": ME, "name": "Ada", "kind": "user", "avatar_ref": "a.u.me.ava" },
                "at_ms": 1_730_000_020_000_i64,
                "mine": true
            }]
        })],
    );

    let gw = MockGateway::start(state).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);
    let _hello = driver.hello().await.unwrap();
    gw.wait_for_subscribe_gen(0).await;

    let (_, mut rx) = driver.subscribe(SubscribeReq { from: SubscribeFrom::Now }).await.unwrap();

    // 1. Cold fallback change with omitted `chat` AND `reaction: None` must recover chat via
    // `messages.get` and hydrate `OK` -> `👌` via `reactions.list`.
    gw.state.lock().await.broadcast_change(json!({
        "kind": "reaction",
        "op": "update",
        "message_id": "7200000000000000601",
        "at_ms": 1_730_000_020_500_i64
    }));

    let ev1 = next_envelope(&mut rx, |e| matches!(e, InboundEvent::ReactionChanged(_))).await;
    let InboundEvent::ReactionChanged(r1) = ev1.payload else { unreachable!() };
    assert_eq!(r1.target.space_id.as_str(), "oc_eng_shared_1");
    assert_eq!(r1.target.source_id.as_ref().map(|s| s.as_str()), Some("7200000000000000601"));
    assert_eq!(r1.emoji, EmojiRef::unicode("👌"));
    assert_eq!(r1.op, ReactionOp::Add);
    assert_eq!(r1.actor_origin, ActorOrigin::Unknown);
    assert_eq!(r1.actor.avatar_asset_id.as_ref().map(|a| a.as_str()), Some("a.u.me.ava"));
    assert_eq!(ev1.occurred_at.as_i64(), 1_730_000_020_000_i64);

    // 2. Warm live message + peer reaction via fallback -> `SelfManual` when owner reacts later, and removal when emptied.
    {
        let mut st = gw.state.lock().await;
        st.reactions.remove("7200000000000000601");
        st.broadcast_change(json!({
            "kind": "reaction",
            "op": "update",
            "chat": SPACE_ID,
            "message_id": "7200000000000000601",
            "at_ms": 1_730_000_025_000_i64
        }));
    }
    let ev2 = next_event(&mut rx, |e| matches!(e, InboundEvent::ReactionChanged(_))).await;
    let InboundEvent::ReactionChanged(r2) = ev2 else { unreachable!() };
    assert_eq!(r2.op, ReactionOp::Remove);
    assert_eq!(r2.actor_origin, ActorOrigin::SelfManual);
    assert_eq!(r2.emoji, EmojiRef::unicode("👌"));

    // 3. Re-add on warm cache counts as `SelfManual`.
    {
        let mut st = gw.state.lock().await;
        st.reactions.insert(
            "7200000000000000601".to_string(),
            vec![json!({ "emoji": "OK", "count": 1, "users": [ME], "mine": true })],
        );
        st.broadcast_change(json!({
            "kind": "reaction",
            "op": "update",
            "chat": SPACE_ID,
            "message_id": "7200000000000000601",
            "at_ms": 1_730_000_026_000_i64
        }));
    }
    let ev3 = next_event(&mut rx, |e| matches!(e, InboundEvent::ReactionChanged(_))).await;
    let InboundEvent::ReactionChanged(r3) = ev3 else { unreachable!() };
    assert_eq!(r3.op, ReactionOp::Add);
    assert_eq!(r3.actor_origin, ActorOrigin::SelfManual);

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn plugin_reaction_echo_classified_as_self_via_plugin_on_fallback_update() {
    let dir = tempfile::tempdir().unwrap();
    let gw = MockGateway::start(GatewayState::full()).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);
    let _hello = driver.hello().await.unwrap();
    gw.wait_for_subscribe_gen(0).await;

    let (_, mut rx) = driver.subscribe(SubscribeReq { from: SubscribeFrom::Now }).await.unwrap();

    let receipt = driver
        .mutate_reaction(ReactionReq {
            expected_sender: PrincipalId::from(ME),
            expected_mode: AccountMode::DelegatedUser,
            target: MessageLocator::from_source(SPACE_ID, "7200000000000000602"),
            op: ReactionOp::Add,
            reaction: steve_channel_api::ReactionValue::Emoji { emoji: EmojiRef::unicode("👀") },
            reaction_id: None,
            idempotency_key: steve_channel_api::IdempotencyKey::from("idem-rx-echo-1"),
        })
        .await
        .unwrap();
    assert!(receipt.is_some());

    {
        let mut st = gw.state.lock().await;
        st.reactions.insert(
            "7200000000000000602".to_string(),
            vec![json!({ "emoji": "OnIt", "count": 1, "users": [ME], "mine": true })],
        );
        st.broadcast_change(json!({
            "kind": "reaction",
            "op": "update",
            "chat": SPACE_ID,
            "message_id": "7200000000000000602",
            "at_ms": 1_730_000_030_000_i64
        }));
    }

    let ev = next_event(&mut rx, |e| matches!(e, InboundEvent::ReactionChanged(_))).await;
    let InboundEvent::ReactionChanged(rc) = ev else { unreachable!() };
    assert_eq!(rc.op, ReactionOp::Add);
    assert_eq!(rc.actor_origin, ActorOrigin::SelfViaPlugin { idempotency_key: None });

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn history_and_get_messages_hydrate_reactions_and_degrade_on_rpc_error() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = GatewayState::full();
    state.messages.insert(
        "7200000000000000701".to_string(),
        json!({
            "id": "7200000000000000701",
            "chat": SPACE_ID,
            "sender": { "id": PEER, "name": "Bob", "kind": "user" },
            "created_ms": 1_730_000_001_000_i64,
            "content": { "type": "text", "text": "history msg 1" },
        }),
    );
    state.messages.insert(
        "7200000000000000702".to_string(),
        json!({
            "id": "7200000000000000702",
            "chat": SPACE_ID,
            "sender": { "id": PEER, "name": "Bob", "kind": "user" },
            "created_ms": 1_730_000_002_000_i64,
            "content": { "type": "text", "text": "history msg 2" },
        }),
    );
    state.reactions.insert(
        "7200000000000000701".to_string(),
        vec![json!({
            "emoji": "OK",
            "count": 1,
            "users": [ME],
            "mine": true,
            "actors": [{ "user": { "id": ME, "name": "Ada", "kind": "user" }, "at_ms": 1_730_000_001_500_i64, "mine": true }]
        })],
    );
    // Legacy payload without `actors` or `mine`: still sets `reactors` and detects self via user id.
    state.reactions.insert(
        "7200000000000000702".to_string(),
        vec![json!({ "emoji": "THUMBSUP", "count": 2, "users": [PEER, ME] })],
    );

    let gw = MockGateway::start(state).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);
    let _hello = driver.hello().await.unwrap();

    let page = driver
        .list_history(HistoryReq {
            space_id: RemoteSpaceId::from(SPACE_ID),
            from_ms: TimestampMs::new(1_730_000_000_000),
            to_ms: TimestampMs::new(1_730_000_010_000),
            limit: 10,
            order: HistoryOrder::Asc,
            page_token: None,
        })
        .await
        .unwrap();
    assert_eq!(page.messages.len(), 2);
    assert_eq!(page.messages[0].reactions.len(), 1);
    assert_eq!(page.messages[0].reactions[0].emoji, EmojiRef::unicode("👌"));
    assert!(page.messages[0].reactions[0].includes_self);
    assert_eq!(page.messages[0].reactions[0].reactors, vec![PrincipalId::from(ME)]);

    assert_eq!(page.messages[1].reactions.len(), 1);
    assert_eq!(page.messages[1].reactions[0].emoji, EmojiRef::unicode("👍"));
    assert_eq!(page.messages[1].reactions[0].count, 2);
    assert!(page.messages[1].reactions[0].includes_self);

    // Fault on reactions.list must still let `get_messages` succeed with empty reactions.
    gw.state.lock().await.reactions_list_faults.push_back(GatewayFault {
        code: "upstream".to_string(),
        retry_after_ms: None,
        lark_code: None,
        field: None,
    });
    let got = driver
        .get_messages(GetMessagesReq { locators: vec![MessageLocator::from_source(SPACE_ID, "7200000000000000701")] })
        .await
        .unwrap();
    assert_eq!(got.len(), 1);
    assert!(got[0].as_ref().unwrap().reactions.is_empty());

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn structured_auto_reaction_consumes_echo_token_so_manual_readd_is_self_manual() {
    let dir = tempfile::tempdir().unwrap();
    let gw = MockGateway::start(GatewayState::full()).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);
    let _hello = driver.hello().await.unwrap();
    gw.wait_for_subscribe_gen(0).await;

    let (_, mut rx) = driver.subscribe(SubscribeReq { from: SubscribeFrom::Now }).await.unwrap();

    // Outbound plugin reaction queues an echo token; the structured echo carries `auto: true` and
    // must still consume the token (including case-insensitive emoji matching).
    driver
        .mutate_reaction(ReactionReq {
            expected_sender: PrincipalId::from(ME),
            expected_mode: AccountMode::DelegatedUser,
            target: MessageLocator::from_source(SPACE_ID, "7200000000000000751"),
            op: ReactionOp::Add,
            reaction: ReactionValue::Emoji { emoji: EmojiRef::unicode("👀") },
            reaction_id: None,
            idempotency_key: IdempotencyKey::from("idem-auto-echo-consume-1"),
        })
        .await
        .unwrap();

    gw.state.lock().await.broadcast_change(json!({
        "kind": "reaction",
        "op": "update",
        "chat": SPACE_ID,
        "message_id": "7200000000000000751",
        "mine": true,
        "at_ms": 1_730_000_040_000_i64,
        "reaction": {
            "action": "add",
            "emoji": "onit",
            "user": { "id": ME, "name": "Ada", "kind": "user" },
            "at_ms": 1_730_000_040_000_i64,
            "mine": true,
            "auto": true
        }
    }));
    let ev1 = next_event(&mut rx, |e| matches!(e, InboundEvent::ReactionChanged(_))).await;
    let InboundEvent::ReactionChanged(r1) = ev1 else { unreachable!() };
    assert_eq!(r1.actor_origin, ActorOrigin::SelfViaPlugin { idempotency_key: None });

    gw.state.lock().await.broadcast_change(json!({
        "kind": "reaction",
        "op": "update",
        "chat": SPACE_ID,
        "message_id": "7200000000000000751",
        "mine": true,
        "at_ms": 1_730_000_041_000_i64,
        "reaction": {
            "action": "remove",
            "emoji": "OnIt",
            "user": { "id": ME, "name": "Ada", "kind": "user" },
            "at_ms": 1_730_000_041_000_i64,
            "mine": true,
            "auto": true
        }
    }));
    let ev2 = next_event(&mut rx, |e| matches!(e, InboundEvent::ReactionChanged(_))).await;
    let InboundEvent::ReactionChanged(r2) = ev2 else { unreachable!() };
    assert_eq!(r2.op, ReactionOp::Remove);

    // Owner manually re-adds the same emoji immediately inside `PLUGIN_REACTION_ECHO_TTL`: because
    // the prior `auto: true` event consumed the echo token, this must classify as `SelfManual`.
    gw.state.lock().await.broadcast_change(json!({
        "kind": "reaction",
        "op": "update",
        "chat": SPACE_ID,
        "message_id": "7200000000000000751",
        "mine": true,
        "at_ms": 1_730_000_042_000_i64,
        "reaction": {
            "action": "add",
            "emoji": "OnIt",
            "user": { "id": ME, "name": "Ada", "kind": "user" },
            "at_ms": 1_730_000_042_000_i64,
            "mine": true,
            "auto": false
        }
    }));
    let ev3 = next_event(&mut rx, |e| matches!(e, InboundEvent::ReactionChanged(_))).await;
    let InboundEvent::ReactionChanged(r3) = ev3 else { unreachable!() };
    assert_eq!(r3.op, ReactionOp::Add);
    assert_eq!(r3.actor_origin, ActorOrigin::SelfManual);

    let _ = stop_tx.send(true);
}

async fn recv_msg_and_ack(
    driver: &OpenLarkDriver,
    sub: &SubscriptionId,
    rx: &mut tokio::sync::mpsc::Receiver<steve_channel_api::InboundBatch>,
    target_id: &str,
) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        let batch = tokio::time::timeout(rem, rx.recv()).await.expect("timed out waiting for inbound event").unwrap();
        let seq = batch.seq;
        let matched = batch.events.iter().any(|env| {
            matches!(
                &env.payload,
                InboundEvent::MessageCreated(m)
                    if m.locator.source_id.as_ref().map(|s| s.as_str()) == Some(target_id)
            )
        });
        driver.ack(AckBatchReq { subscription: sub.clone(), seq }).await.unwrap();
        if matched {
            return;
        }
    }
}

#[tokio::test]
async fn fallback_reaction_batch_dedupes_batches_caps_cools_down_and_never_blocks_live_messages() {
    struct ManualReactionClock {
        now: std::sync::Mutex<std::time::Instant>,
        notify: tokio::sync::Notify,
    }
    impl ManualReactionClock {
        fn new() -> std::sync::Arc<Self> {
            std::sync::Arc::new(Self {
                now: std::sync::Mutex::new(std::time::Instant::now()),
                notify: tokio::sync::Notify::new(),
            })
        }
        fn advance(&self, delta: Duration) {
            *self.now.lock().unwrap() += delta;
            self.notify.notify_waiters();
        }
    }
    impl ReactionClock for ManualReactionClock {
        fn now(&self) -> std::time::Instant {
            *self.now.lock().unwrap()
        }
        fn sleep_until(
            &self,
            deadline: std::time::Instant,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
            Box::pin(async move {
                loop {
                    let notified = self.notify.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    if *self.now.lock().unwrap() >= deadline {
                        return;
                    }
                    notified.await;
                }
            })
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let (gate1_tx, gate1_rx) = watch::channel(false);
    let mut state = GatewayState::minimal();
    state.features.push("im.v1".to_string());
    state.scopes = vec!["chats.read".to_string(), "messages.read".to_string()];
    state.reactions_list_gate = Some(gate1_rx);
    state.reactions.insert(
        "7200000000000000801".to_string(),
        vec![json!({ "emoji": "OK", "count": 1, "users": [ME], "mine": true })],
    );
    state
        .reactions
        .insert("7200000000000000802".to_string(), vec![json!({ "emoji": "THUMBSUP", "count": 1, "users": [PEER] })]);
    state
        .reactions
        .insert("7200000000000000806".to_string(), vec![json!({ "emoji": "OK", "count": 1, "users": [PEER] })]);
    state
        .reactions
        .insert("7200000000000000808".to_string(), vec![json!({ "emoji": "THUMBSUP", "count": 1, "users": [PEER] })]);
    state
        .reactions
        .insert("7200000000000000811".to_string(), vec![json!({ "emoji": "OK", "count": 1, "users": [PEER] })]);

    let gw = MockGateway::start(state).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let mut settings = gw.settings(dir.path());
    settings.timing.reaction_hydrate_timeout = Duration::from_millis(200);
    settings.timing.fallback_reaction_cooldown = Duration::from_millis(120);
    settings.timing.fallback_reaction_window = Duration::from_millis(250);
    let clock1 = ManualReactionClock::new();
    let driver = OpenLarkDriver::start_with_reaction_clock(settings.clone(), stop_rx, clock1.clone());
    let _hello = driver.hello().await.unwrap();
    gw.wait_for_subscribe_gen(0).await;

    let (sub1, mut rx) = driver.subscribe(SubscribeReq { from: SubscribeFrom::Now }).await.unwrap();

    // 1. Multiple duplicate fallback changes for two messages BEFORE a live message in the same
    // batch: hold `reactions.list` behind an explicit gate so the live message must arrive before
    // the fallback RPC is released, then verify ONE coalesced `reactions.list` RPC is sent.
    let rpc_notify_1 = gw.state.lock().await.rpc_started_notify.clone();
    gw.state.lock().await.broadcast_changes_batch(vec![
        json!({ "kind": "reaction", "op": "update", "chat": SPACE_ID, "message_id": "7200000000000000801", "at_ms": 1_730_000_050_001_i64 }),
        json!({ "kind": "reaction", "op": "update", "chat": SPACE_ID, "message_id": "7200000000000000801", "at_ms": 1_730_000_050_002_i64 }),
        json!({ "kind": "reaction", "op": "update", "chat": SPACE_ID, "message_id": "7200000000000000802", "at_ms": 1_730_000_050_003_i64 }),
        json!({ "kind": "reaction", "op": "update", "chat": SPACE_ID, "message_id": "7200000000000000801", "at_ms": 1_730_000_050_004_i64 }),
        json!({ "kind": "reaction", "op": "update", "chat": SPACE_ID, "message_id": "7200000000000000802", "at_ms": 1_730_000_050_005_i64 }),
        json!({
            "kind": "message",
            "op": "upsert",
            "chat": SPACE_ID,
            "message": {
                "id": "7200000000000000803",
                "chat": SPACE_ID,
                "sender": { "id": PEER, "name": "Bob", "kind": "user" },
                "created_ms": 1_730_000_050_010_i64,
                "content": { "type": "text", "text": "live must precede fallback reactions" }
            }
        }),
    ]);

    let start_wait_1 = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let notified = rpc_notify_1.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if gw.state.lock().await.rpc_started.iter().any(|(m, _)| m == "reactions.list") {
            break;
        }
        let rem = start_wait_1.saturating_duration_since(tokio::time::Instant::now());
        tokio::time::timeout(rem, notified).await.expect("reactions.list did not start");
    }
    recv_msg_and_ack(&driver, &sub1.subscription, &mut rx, "7200000000000000803").await;
    let _ = gate1_tx.send(true);

    let mut observed = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while observed.len() < 2 {
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        let batch = tokio::time::timeout(rem, rx.recv()).await.expect("timed out waiting for events").unwrap();
        let seq = batch.seq;
        observed.extend(batch.events);
        driver.ack(AckBatchReq { subscription: sub1.subscription.clone(), seq }).await.unwrap();
    }
    assert!(matches!(&observed[0].payload, InboundEvent::ReactionChanged(_)));
    assert!(matches!(&observed[1].payload, InboundEvent::ReactionChanged(_)));

    let list_calls_1: Vec<Vec<String>> = gw
        .state
        .lock()
        .await
        .rpc_calls
        .iter()
        .filter(|(m, _)| m == "reactions.list")
        .map(|(_, p)| serde_json::from_value::<StrictReactionsList>(p.clone()).unwrap().messages)
        .collect();
    assert_eq!(list_calls_1.len(), 1, "duplicates in one batch must coalesce into 1 RPC");
    assert_eq!(list_calls_1[0], vec!["7200000000000000801", "7200000000000000802"]);

    // 2. A batch with 115 distinct fallback message IDs splits into two RPCs (100 + 15) with ZERO drops.
    {
        let mut st = gw.state.lock().await;
        st.reactions_list_gate = None;
        st.rpc_calls.clear();
        let mut items = Vec::with_capacity(116);
        for i in 0..115_u64 {
            let mid = format!("{}", 7200000000000001000_u64 + i);
            items.push(json!({ "kind": "reaction", "op": "update", "chat": SPACE_ID, "message_id": mid, "at_ms": 1_730_000_051_000_i64 }));
        }
        items.push(json!({
            "kind": "message",
            "op": "upsert",
            "chat": SPACE_ID,
            "message": {
                "id": "7200000000000000804",
                "chat": SPACE_ID,
                "sender": { "id": PEER, "name": "Bob", "kind": "user" },
                "created_ms": 1_730_000_051_100_i64,
                "content": { "type": "text", "text": "sync after 115 reactions" }
            }
        }));
        st.broadcast_changes_batch(items);
    }
    recv_msg_and_ack(&driver, &sub1.subscription, &mut rx, "7200000000000000804").await;
    driver.flush_reaction_worker().await;
    let list_calls_2: Vec<Vec<String>> = gw
        .state
        .lock()
        .await
        .rpc_calls
        .iter()
        .filter(|(m, _)| m == "reactions.list")
        .map(|(_, p)| serde_json::from_value::<StrictReactionsList>(p.clone()).unwrap().messages)
        .collect();
    assert_eq!(list_calls_2.len(), 2, "115 fallback IDs must split across 2 batched RPCs without dropping 101..115");
    assert_eq!(list_calls_2[0].len(), 100);
    assert_eq!(list_calls_2[1].len(), 15);
    let queried_all: std::collections::HashSet<String> = list_calls_2.into_iter().flatten().collect();
    assert_eq!(queried_all.len(), 115);
    assert!(driver.reaction_worker_metrics().batch_cap_deferred >= 1);
    clock1.advance(settings.timing.fallback_reaction_window);

    // 3a. Failed fallback `reactions.list` enters cooldown without blocking live traffic, keeps both
    //     806 and 808 queued, and delivers both once cooldown expires.
    {
        let mut st = gw.state.lock().await;
        st.rpc_calls.clear();
        st.reactions_list_faults.push_back(GatewayFault {
            code: "upstream".to_string(),
            retry_after_ms: None,
            lark_code: None,
            field: None,
        });
        st.broadcast_changes_batch(vec![
            json!({
                "kind": "reaction", "op": "update", "chat": SPACE_ID, "message_id": "7200000000000000806", "at_ms": 1_730_000_052_000_i64
            }),
            json!({
                "kind": "message",
                "op": "upsert",
                "chat": SPACE_ID,
                "message": {
                    "id": "7200000000000000807",
                    "chat": SPACE_ID,
                    "sender": { "id": PEER, "name": "Bob", "kind": "user" },
                    "created_ms": 1_730_000_052_100_i64,
                    "content": { "type": "text", "text": "fence 1" }
                }
            }),
        ]);
    }
    recv_msg_and_ack(&driver, &sub1.subscription, &mut rx, "7200000000000000807").await;
    driver.flush_reaction_worker().await;
    {
        let mut st = gw.state.lock().await;
        st.broadcast_changes_batch(vec![
            json!({
                "kind": "reaction", "op": "update", "chat": SPACE_ID, "message_id": "7200000000000000808", "at_ms": 1_730_000_052_200_i64
            }),
            json!({
                "kind": "message",
                "op": "upsert",
                "chat": SPACE_ID,
                "message": {
                    "id": "7200000000000000809",
                    "chat": SPACE_ID,
                    "sender": { "id": PEER, "name": "Bob", "kind": "user" },
                    "created_ms": 1_730_000_052_300_i64,
                    "content": { "type": "text", "text": "fence 2 during cooldown" }
                }
            }),
        ]);
    }
    recv_msg_and_ack(&driver, &sub1.subscription, &mut rx, "7200000000000000809").await;
    driver.flush_reaction_worker().await;
    let cooldown_calls_during = gw.state.lock().await.rpc_calls.iter().filter(|(m, _)| m == "reactions.list").count();
    assert_eq!(cooldown_calls_during, 1, "subsequent fallback reaction must wait in queue during cooldown");
    clock1.advance(settings.timing.fallback_reaction_cooldown);

    let mut retried_msgs = std::collections::HashSet::new();
    let retry_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while retried_msgs.len() < 2 {
        let rem = retry_deadline.saturating_duration_since(tokio::time::Instant::now());
        let batch =
            tokio::time::timeout(rem, rx.recv()).await.expect("timed out waiting for cooldown retries").unwrap();
        let seq = batch.seq;
        for env in batch.events {
            if let InboundEvent::ReactionChanged(r) = env.payload
                && let Some(sid) = r.target.source_id.as_ref().map(|s| s.as_str())
                && matches!(sid, "7200000000000000806" | "7200000000000000808")
            {
                retried_msgs.insert(sid.to_string());
            }
        }
        driver.ack(AckBatchReq { subscription: sub1.subscription.clone(), seq }).await.unwrap();
    }
    assert_eq!(retried_msgs.len(), 2, "both failed and cooldown-deferred reactions must retry and emit");
    let metrics_3a = driver.reaction_worker_metrics();
    assert!(metrics_3a.list_rpc_retries >= 1);
    assert!(metrics_3a.cooldown_deferred >= 1);
    clock1.advance(settings.timing.fallback_reaction_window);

    // 3b. Timed-out fallback `reactions.list` triggers cooldown and auto-retries when latency recovers.
    let (gate3b_tx, gate3b_rx) = watch::channel(false);
    let rpc_notify_3b = {
        let mut st = gw.state.lock().await;
        st.reactions_list_gate = Some(gate3b_rx);
        st.rpc_started.clear();
        let notify = st.rpc_started_notify.clone();
        st.broadcast_change(json!({
            "kind": "reaction", "op": "update", "chat": SPACE_ID, "message_id": "7200000000000000811", "at_ms": 1_730_000_053_000_i64
        }));
        notify
    };
    let start_wait_3b = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let notified = rpc_notify_3b.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if gw.state.lock().await.rpc_started.iter().any(|(m, _)| m == "reactions.list") {
            break;
        }
        let rem = start_wait_3b.saturating_duration_since(tokio::time::Instant::now());
        tokio::time::timeout(rem, notified).await.expect("timed out waiting for reactions.list start");
    }
    clock1.advance(settings.timing.reaction_hydrate_timeout);
    let timeout_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while driver.reaction_worker_metrics().list_rpc_timeouts == 0 {
        assert!(tokio::time::Instant::now() < timeout_deadline, "timed out waiting for reactions.list timeout metric");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    gw.state.lock().await.reactions_list_gate = None;
    let _ = gate3b_tx.send(true);
    clock1.advance(settings.timing.fallback_reaction_cooldown);
    let recovered_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let rem = recovered_deadline.saturating_duration_since(tokio::time::Instant::now());
        let batch =
            tokio::time::timeout(rem, rx.recv()).await.expect("timed out waiting for timeout recovery").unwrap();
        let seq = batch.seq;
        let got_811 = batch.events.iter().any(|env| {
            matches!(
                &env.payload,
                InboundEvent::ReactionChanged(r) if r.target.source_id.as_ref().map(|s| s.as_str()) == Some("7200000000000000811")
            )
        });
        driver.ack(AckBatchReq { subscription: sub1.subscription.clone(), seq }).await.unwrap();
        if got_811 {
            break;
        }
    }
    let _ = stop_tx.send(true);

    // 4. Sliding window rate cap across 8 separate batches limits in-window RPCs to 6 and drains the
    //    deferred 7th/8th reactions cleanly once the short window rotates.
    let dir2 = tempfile::tempdir().unwrap();
    let gw2 = MockGateway::start({
        let mut s = GatewayState::minimal();
        s.features.push("im.v1".to_string());
        s.scopes = vec!["chats.read".to_string(), "messages.read".to_string()];
        for i in 0..8_u64 {
            let mid = format!("{}", 7200000000000000900_u64 + i);
            s.reactions.insert(mid, vec![json!({ "emoji": "THUMBSUP", "count": 1, "users": [PEER] })]);
        }
        s
    })
    .await;
    let (stop_tx2, stop_rx2) = watch::channel(false);
    let mut settings2 = gw2.settings(dir2.path());
    settings2.timing.fallback_reaction_window = Duration::from_millis(400);
    settings2.timing.fallback_reaction_cooldown = Duration::from_millis(40);
    let clock2 = ManualReactionClock::new();
    let driver2 = OpenLarkDriver::start_with_reaction_clock(settings2.clone(), stop_rx2, clock2.clone());
    let _ = driver2.hello().await.unwrap();
    gw2.wait_for_subscribe_gen(0).await;
    let (sub2, mut rx2) = driver2.subscribe(SubscribeReq { from: SubscribeFrom::Now }).await.unwrap();

    let mut seen_window_reactions = std::collections::HashSet::new();
    for i in 0..6_u64 {
        let mid = format!("{}", 7200000000000000900_u64 + i);
        let fence_id = format!("{}", 7200000000000000950_u64 + i);
        gw2.state.lock().await.broadcast_changes_batch(vec![
            json!({ "kind": "reaction", "op": "update", "chat": SPACE_ID, "message_id": mid, "at_ms": 1_730_000_060_000_i64 + i as i64 }),
            json!({
                "kind": "message",
                "op": "upsert",
                "chat": SPACE_ID,
                "message": {
                    "id": fence_id,
                    "chat": SPACE_ID,
                    "sender": { "id": PEER, "name": "Bob", "kind": "user" },
                    "created_ms": 1_730_000_060_100_i64 + i as i64,
                    "content": { "type": "text", "text": "window fence" }
                }
            }),
        ]);
        let step_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        let mut got_msg = false;
        while !got_msg || !seen_window_reactions.contains(&mid) {
            let rem = step_deadline.saturating_duration_since(tokio::time::Instant::now());
            let batch =
                tokio::time::timeout(rem, rx2.recv()).await.expect("timed out waiting for in-window batch").unwrap();
            let seq = batch.seq;
            for env in batch.events {
                match env.payload {
                    InboundEvent::MessageCreated(m)
                        if m.locator.source_id.as_ref().map(|s| s.as_str()) == Some(fence_id.as_str()) =>
                    {
                        got_msg = true;
                    }
                    InboundEvent::ReactionChanged(r) => {
                        if let Some(sid) = r.target.source_id.as_ref().map(|s| s.as_str()) {
                            seen_window_reactions.insert(sid.to_string());
                        }
                    }
                    _ => {}
                }
            }
            driver2.ack(AckBatchReq { subscription: sub2.subscription.clone(), seq }).await.unwrap();
        }
    }
    for i in 6..8_u64 {
        let mid = format!("{}", 7200000000000000900_u64 + i);
        let fence_id = format!("{}", 7200000000000000950_u64 + i);
        gw2.state.lock().await.broadcast_changes_batch(vec![
            json!({ "kind": "reaction", "op": "update", "chat": SPACE_ID, "message_id": mid, "at_ms": 1_730_000_060_000_i64 + i as i64 }),
            json!({
                "kind": "message",
                "op": "upsert",
                "chat": SPACE_ID,
                "message": {
                    "id": fence_id,
                    "chat": SPACE_ID,
                    "sender": { "id": PEER, "name": "Bob", "kind": "user" },
                    "created_ms": 1_730_000_060_100_i64 + i as i64,
                    "content": { "type": "text", "text": "post-cap live fence" }
                }
            }),
        ]);
        recv_msg_and_ack(&driver2, &sub2.subscription, &mut rx2, &fence_id).await;
    }
    driver2.flush_reaction_worker().await;
    let window_calls_before_rollover =
        gw2.state.lock().await.rpc_calls.iter().filter(|(m, _)| m == "reactions.list").count();
    assert_eq!(
        window_calls_before_rollover, 6,
        "per-window cap must bound in-window fallback reactions.list RPCs to 6"
    );
    assert!(driver2.reaction_worker_metrics().window_cap_deferred >= 1);
    clock2.advance(settings2.timing.fallback_reaction_window);

    let drain_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while seen_window_reactions.len() < 8 {
        let rem = drain_deadline.saturating_duration_since(tokio::time::Instant::now());
        let batch =
            tokio::time::timeout(rem, rx2.recv()).await.expect("timed out waiting for post-window drain").unwrap();
        let seq = batch.seq;
        for env in batch.events {
            if let InboundEvent::ReactionChanged(r) = env.payload
                && let Some(sid) = r.target.source_id.as_ref().map(|s| s.as_str())
                && sid.starts_with("720000000000000090")
            {
                seen_window_reactions.insert(sid.to_string());
            }
        }
        driver2.ack(AckBatchReq { subscription: sub2.subscription.clone(), seq }).await.unwrap();
    }
    assert_eq!(seen_window_reactions.len(), 8, "all 8 reactions must eventually emit after window rollover");
    let _ = stop_tx2.send(true);
}

#[tokio::test]
async fn cross_batch_live_messages_and_cross_pass_reaction_ordering_never_block_or_invert() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = GatewayState::full();
    state.messages.insert(
        "7200000000000002001".to_string(),
        json!({
            "id": "7200000000000002001",
            "chat": SPACE_ID,
            "sender": { "id": PEER, "name": "Bob", "kind": "user" },
            "created_ms": 1_730_000_070_000_i64,
            "content": { "type": "text", "text": "chatless structured target" },
        }),
    );
    state
        .reactions
        .insert("7200000000000002003".to_string(), vec![json!({ "emoji": "OK", "count": 1, "users": [PEER] })]);
    state.messages_get_delay = Some(Duration::from_millis(450));

    let gw = MockGateway::start(state).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let mut settings = gw.settings(dir.path());
    settings.timing.reaction_hydrate_timeout = Duration::from_secs(2);
    let driver = OpenLarkDriver::start(settings, stop_rx);
    let _hello = driver.hello().await.unwrap();
    gw.wait_for_subscribe_gen(0).await;
    let (sub, mut rx) = driver.subscribe(SubscribeReq { from: SubscribeFrom::Now }).await.unwrap();

    // A. Chatless structured reaction triggers slow `messages.get` in worker; a separate live
    //    message frame sent AFTER `messages.get` starts must still deliver immediately (< 250 ms).
    let notify_a = gw.state.lock().await.rpc_started_notify.clone();
    gw.state.lock().await.broadcast_change(json!({
        "kind": "reaction",
        "op": "update",
        "message_id": "7200000000000002001",
        "at_ms": 1_730_000_070_100_i64,
        "reaction": {
            "action": "add",
            "emoji": "THUMBSUP",
            "user": { "id": PEER, "name": "Bob", "kind": "user" },
            "at_ms": 1_730_000_070_100_i64,
            "mine": false,
            "auto": false
        }
    }));
    let start_wait = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        if gw.state.lock().await.rpc_started.iter().any(|(m, _)| m == "messages.get") {
            break;
        }
        let rem = start_wait.saturating_duration_since(tokio::time::Instant::now());
        tokio::time::timeout(rem, notify_a.notified()).await.expect("messages.get did not start");
    }
    let live_started_a = std::time::Instant::now();
    gw.state.lock().await.broadcast_change(json!({
        "kind": "message",
        "op": "upsert",
        "chat": SPACE_ID,
        "message": {
            "id": "7200000000000002002",
            "chat": SPACE_ID,
            "sender": { "id": PEER, "name": "Bob", "kind": "user" },
            "created_ms": 1_730_000_070_200_i64,
            "content": { "type": "text", "text": "live message must overtake slow messages.get" }
        }
    }));
    recv_msg_and_ack(&driver, &sub.subscription, &mut rx, "7200000000000002002").await;
    assert!(
        live_started_a.elapsed() < Duration::from_millis(250),
        "live message blocked behind cross-batch messages.get ({:?})",
        live_started_a.elapsed()
    );
    let ev_2001 = next_event(&mut rx, |e| {
        matches!(e, InboundEvent::ReactionChanged(r) if r.target.source_id.as_ref().map(|s| s.as_str()) == Some("7200000000000002001"))
    })
    .await;
    assert!(matches!(ev_2001, InboundEvent::ReactionChanged(_)));

    // B. Fallback `reactions.list` slow (450 ms); a separate live frame sent AFTER `reactions.list`
    //    starts must deliver immediately (< 250 ms), and the fallback reaction must still emit.
    {
        let mut st = gw.state.lock().await;
        st.messages_get_delay = None;
        st.reactions_list_delay = Some(Duration::from_millis(450));
        st.rpc_started.clear();
        st.broadcast_change(json!({
            "kind": "reaction",
            "op": "update",
            "chat": SPACE_ID,
            "message_id": "7200000000000002003",
            "at_ms": 1_730_000_071_000_i64
        }));
    }
    let start_wait_b = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        if gw.state.lock().await.rpc_started.iter().any(|(m, _)| m == "reactions.list") {
            break;
        }
        let rem = start_wait_b.saturating_duration_since(tokio::time::Instant::now());
        tokio::time::timeout(rem, notify_a.notified()).await.expect("reactions.list did not start");
    }
    let live_started_b = std::time::Instant::now();
    gw.state.lock().await.broadcast_change(json!({
        "kind": "message",
        "op": "upsert",
        "chat": SPACE_ID,
        "message": {
            "id": "7200000000000002004",
            "chat": SPACE_ID,
            "sender": { "id": PEER, "name": "Bob", "kind": "user" },
            "created_ms": 1_730_000_071_100_i64,
            "content": { "type": "text", "text": "live message must overtake slow reactions.list" }
        }
    }));
    recv_msg_and_ack(&driver, &sub.subscription, &mut rx, "7200000000000002004").await;
    assert!(
        live_started_b.elapsed() < Duration::from_millis(250),
        "live message blocked behind cross-batch reactions.list ({:?})",
        live_started_b.elapsed()
    );
    let ev_2003 = next_event(&mut rx, |e| {
        matches!(e, InboundEvent::ReactionChanged(r) if r.target.source_id.as_ref().map(|s| s.as_str()) == Some("7200000000000002003"))
    })
    .await;
    assert!(matches!(ev_2003, InboundEvent::ReactionChanged(_)));

    // C. Same-batch cross-pass ordering: [chatless Add(2005), known-chat Remove(2005)] must emit
    //    Add before Remove and issue ZERO `messages.get` RPCs for 2005.
    {
        let mut st = gw.state.lock().await;
        st.reactions_list_delay = None;
        st.rpc_calls.clear();
        st.broadcast_changes_batch(vec![
            json!({
                "kind": "reaction",
                "op": "update",
                "message_id": "7200000000000002005",
                "at_ms": 1_730_000_072_001_i64,
                "reaction": {
                    "action": "add",
                    "emoji": "THUMBSUP",
                    "user": { "id": PEER, "name": "Bob", "kind": "user" },
                    "at_ms": 1_730_000_072_001_i64,
                    "mine": false,
                    "auto": false
                }
            }),
            json!({
                "kind": "reaction",
                "op": "update",
                "chat": SPACE_ID,
                "message_id": "7200000000000002005",
                "at_ms": 1_730_000_072_002_i64,
                "reaction": {
                    "action": "remove",
                    "emoji": "THUMBSUP",
                    "user": { "id": PEER, "name": "Bob", "kind": "user" },
                    "at_ms": 1_730_000_072_002_i64,
                    "mine": false,
                    "auto": false
                }
            }),
            json!({
                "kind": "message",
                "op": "upsert",
                "chat": SPACE_ID,
                "message": {
                    "id": "7200000000000002006",
                    "chat": SPACE_ID,
                    "sender": { "id": PEER, "name": "Bob", "kind": "user" },
                    "created_ms": 1_730_000_072_003_i64,
                    "content": { "type": "text", "text": "cross-pass ordering fence" }
                }
            }),
        ]);
    }
    driver.flush_reaction_worker().await;
    let mut ops_2005 = Vec::new();
    let deadline_c = tokio::time::Instant::now() + Duration::from_secs(3);
    while ops_2005.len() < 2 {
        let rem = deadline_c.saturating_duration_since(tokio::time::Instant::now());
        let batch =
            tokio::time::timeout(rem, rx.recv()).await.expect("timed out waiting for 2005 reaction sequence").unwrap();
        let seq = batch.seq;
        for env in batch.events {
            if let InboundEvent::ReactionChanged(r) = env.payload
                && r.target.source_id.as_ref().map(|s| s.as_str()) == Some("7200000000000002005")
            {
                ops_2005.push(r.op);
            }
        }
        driver.ack(AckBatchReq { subscription: sub.subscription.clone(), seq }).await.unwrap();
    }
    assert_eq!(ops_2005, vec![ReactionOp::Add, ReactionOp::Remove]);
    let get_2005_calls = gw
        .state
        .lock()
        .await
        .rpc_calls
        .iter()
        .filter(|(m, p)| {
            m == "messages.get" && p.get("message").and_then(|v| v.as_str()) == Some("7200000000000002005")
        })
        .count();
    assert_eq!(get_2005_calls, 0, "later known-chat reaction in same batch must backfill chat without RPC");
    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn chatless_reaction_resolution_caps_retries_and_emits_stream_gap_on_exhaustion() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = GatewayState::full();
    for i in 0..10_u64 {
        let mid = format!("{}", 7200000000000002100_u64 + i);
        state.messages.insert(
            mid.clone(),
            json!({
                "id": mid,
                "chat": SPACE_ID,
                "sender": { "id": PEER, "name": "Bob", "kind": "user" },
                "created_ms": 1_730_000_080_000_i64 + i as i64,
                "content": { "type": "text", "text": "chatless target" },
            }),
        );
        state.reactions.insert(mid, vec![json!({ "emoji": "OK", "count": 1, "users": [PEER] })]);
    }

    let gw = MockGateway::start(state).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let mut settings = gw.settings(dir.path());
    settings.timing.fallback_reaction_window = Duration::from_millis(400);
    settings.timing.fallback_reaction_cooldown = Duration::from_millis(25);
    let driver = OpenLarkDriver::start(settings, stop_rx);
    let _hello = driver.hello().await.unwrap();
    gw.wait_for_subscribe_gen(0).await;
    let (sub, mut rx) = driver.subscribe(SubscribeReq { from: SubscribeFrom::Now }).await.unwrap();

    // 1. 10 chatless reactions exceed the 8-RPC window cap: 8 run immediately and #9/#10 drain
    //    after window rollover with ZERO permanent drops.
    let items: Vec<_> = (0..10_u64)
        .map(|i| {
            json!({
                "kind": "reaction",
                "op": "update",
                "message_id": format!("{}", 7200000000000002100_u64 + i),
                "at_ms": 1_730_000_081_000_i64 + i as i64,
            })
        })
        .collect();
    gw.state.lock().await.broadcast_changes_batch(items);

    let mut seen_chatless = std::collections::HashSet::new();
    let deadline_1 = tokio::time::Instant::now() + Duration::from_secs(3);
    while seen_chatless.len() < 10 {
        let rem = deadline_1.saturating_duration_since(tokio::time::Instant::now());
        let batch =
            tokio::time::timeout(rem, rx.recv()).await.expect("timed out waiting for 10 chatless reactions").unwrap();
        let seq = batch.seq;
        for env in batch.events {
            if let InboundEvent::ReactionChanged(r) = env.payload
                && let Some(sid) = r.target.source_id.as_ref().map(|s| s.as_str())
                && sid.starts_with("720000000000000210")
            {
                seen_chatless.insert(sid.to_string());
            }
        }
        driver.ack(AckBatchReq { subscription: sub.subscription.clone(), seq }).await.unwrap();
    }
    assert_eq!(seen_chatless.len(), 10);
    assert!(driver.reaction_worker_metrics().chat_resolve_cap_deferred >= 1);

    // 2. Persistent `messages.get` failures exhaust retries cleanly and emit StreamGap(BufferOverflow).
    {
        let mut st = gw.state.lock().await;
        for _ in 0..5 {
            st.messages_get_faults.push_back(GatewayFault {
                code: "upstream".to_string(),
                retry_after_ms: None,
                lark_code: None,
                field: None,
            });
        }
        st.broadcast_change(json!({
            "kind": "reaction",
            "op": "update",
            "message_id": "7200000000000002200",
            "at_ms": 1_730_000_082_000_i64,
        }));
    }
    let gap_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    let mut saw_overflow_gap = false;
    while !saw_overflow_gap {
        let rem = gap_deadline.saturating_duration_since(tokio::time::Instant::now());
        let batch = tokio::time::timeout(rem, rx.recv())
            .await
            .expect("timed out waiting for retry-exhausted StreamGap")
            .unwrap();
        let seq = batch.seq;
        for env in batch.events {
            if let InboundEvent::StreamGap(gap) = env.payload
                && gap.reason == StreamGapReason::BufferOverflow
            {
                saw_overflow_gap = true;
            }
        }
        driver.ack(AckBatchReq { subscription: sub.subscription.clone(), seq }).await.unwrap();
    }
    assert!(saw_overflow_gap);
    let final_metrics = driver.reaction_worker_metrics();
    assert_eq!(final_metrics.chat_resolve_retries, 4);
    assert!(final_metrics.dropped_retry_exhausted >= 1);
    assert!(final_metrics.stream_gaps_emitted >= 1);
    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn history_reaction_hydration_sub_timeout_degrades_without_failing_page() {
    assert!(
        (3..=5).contains(&steve_plugin_openlark::config::Timing::default().reaction_hydrate_timeout.as_secs()),
        "default reaction hydration timeout must stay in the 3-5 s sub-timeout range below Hub's 15 s list_history budget"
    );
    let dir = tempfile::tempdir().unwrap();
    let mut state = GatewayState::full();
    state.reactions_list_delay = Some(Duration::from_millis(600));
    state.messages.insert(
        "7200000000000000791".to_string(),
        json!({
            "id": "7200000000000000791",
            "chat": SPACE_ID,
            "sender": { "id": PEER, "name": "Bob", "kind": "user" },
            "created_ms": 1_730_000_005_000_i64,
            "content": { "type": "text", "text": "slow reaction hydration test" },
        }),
    );

    let gw = MockGateway::start(state).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let mut settings = gw.settings(dir.path());
    settings.timing.call_timeout = Duration::from_secs(5);
    settings.timing.reaction_hydrate_timeout = Duration::from_millis(100);
    let driver = OpenLarkDriver::start(settings, stop_rx);
    let _hello = driver.hello().await.unwrap();

    let started = std::time::Instant::now();
    let page = driver
        .list_history(HistoryReq {
            space_id: RemoteSpaceId::from(SPACE_ID),
            from_ms: TimestampMs::new(1_730_000_000_000),
            to_ms: TimestampMs::new(1_730_000_010_000),
            limit: 10,
            order: HistoryOrder::Asc,
            page_token: None,
        })
        .await
        .expect("list_history must degrade cleanly when reactions.list exceeds reaction_hydrate_timeout");
    let elapsed = started.elapsed();

    assert_eq!(page.messages.len(), 1);
    assert!(page.messages[0].reactions.is_empty());
    assert!(
        elapsed < Duration::from_millis(450),
        "history page must return promptly at sub-timeout rather than waiting for full 600ms delay / 5s call_timeout (took {elapsed:?})"
    );

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn reaction_worker_aborts_inflight_messages_get_promptly_on_stop() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = GatewayState::full();
    state.messages_get_delay = Some(Duration::from_secs(5));
    state.messages.insert(
        "7200000000000009901".to_string(),
        json!({
            "id": "7200000000000009901",
            "chat": SPACE_ID,
            "sender": { "id": PEER, "name": "Bob", "kind": "user" },
            "created_ms": 1_730_000_080_000_i64,
            "content": { "type": "text", "text": "shutdown target" },
        }),
    );

    let gw = MockGateway::start(state).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let mut settings = gw.settings(dir.path());
    settings.timing.call_timeout = Duration::from_secs(10);
    settings.timing.reaction_hydrate_timeout = Duration::from_secs(5);
    let driver = OpenLarkDriver::start(settings, stop_rx);
    let _hello = driver.hello().await.unwrap();
    gw.wait_for_subscribe_gen(0).await;

    let notify = gw.state.lock().await.rpc_started_notify.clone();
    gw.state.lock().await.broadcast_change(json!({
        "kind": "reaction",
        "op": "update",
        "message_id": "7200000000000009901",
        "at_ms": 1_730_000_080_100_i64,
        "reaction": {
            "action": "add",
            "emoji": "THUMBSUP",
            "user": { "id": PEER, "name": "Bob", "kind": "user" },
            "at_ms": 1_730_000_080_100_i64,
            "mine": false,
            "auto": false
        }
    }));

    let wait_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        if gw.state.lock().await.rpc_started.iter().any(|(m, _)| m == "messages.get") {
            break;
        }
        let rem = wait_deadline.saturating_duration_since(tokio::time::Instant::now());
        tokio::time::timeout(rem, notify.notified()).await.expect("messages.get did not start");
    }

    let stop_started = std::time::Instant::now();
    let _ = stop_tx.send(true);
    driver.flush_reaction_worker().await;
    let elapsed = stop_started.elapsed();
    assert!(
        elapsed < Duration::from_millis(500),
        "reaction worker must exit promptly on stop instead of waiting for 5s messages.get (took {elapsed:?})"
    );
}

#[tokio::test]
async fn chat_changes_emit_space_updated_and_ignore_noisy_unavatar_updates() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = GatewayState::full();
    state.chats.insert(
        "7200999".to_string(),
        json!({
            "id": "7200999",
            "oc": "oc_chat_events_1",
            "kind": "group",
            "name": "Group One",
            "external": false,
            "member_count": 5,
            "bot_count": 1,
        }),
    );

    let gw = MockGateway::start(state).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);
    let _hello = driver.hello().await.unwrap();
    gw.wait_for_subscribe_gen(0).await;

    let (_, mut rx) = driver.subscribe(SubscribeReq { from: SubscribeFrom::Now }).await.unwrap();

    // Prime space cache so diff detects AvatarChanged cleanly.
    let meta = driver.get_space(&RemoteSpaceId::from("oc_chat_events_1")).await.unwrap();
    assert!(meta.avatar_asset_id.is_none());

    // 1. `op: "upsert"` with new avatar emits `AvatarChanged` (resolving to `oc_`).
    gw.state.lock().await.broadcast_change(json!({
        "kind": "chat",
        "op": "upsert",
        "at_ms": 1_730_000_050_000_i64,
        "chat": {
            "id": "7200999",
            "oc": "oc_chat_events_1",
            "kind": "group",
            "name": "Group One",
            "external": false,
            "member_count": 5,
            "bot_count": 1,
            "avatar_ref": "a.c.7200999.v1_new_ava"
        }
    }));
    let ev1 = next_event(&mut rx, |e| matches!(e, InboundEvent::SpaceUpdated(_))).await;
    let InboundEvent::SpaceUpdated(s1) = ev1 else { unreachable!() };
    assert_eq!(s1.space_id.as_str(), "oc_chat_events_1");
    assert_eq!(s1.change, steve_channel_api::SpaceChangeKind::AvatarChanged);
    assert_eq!(
        s1.metadata.as_ref().and_then(|m| m.avatar_asset_id.as_ref()).map(|a| a.as_str()),
        Some("a.c.7200999.v1_new_ava")
    );

    // 2. Identical `op: "upsert"` AND bare `op: "update"` feed-card bump emit nothing and call NO `chats.get`.
    let calls_before = gw.state.lock().await.rpc_calls.iter().filter(|(m, _)| m == "chats.get").count();
    {
        let mut st = gw.state.lock().await;
        st.broadcast_change(json!({
            "kind": "chat",
            "op": "upsert",
            "at_ms": 1_730_000_051_000_i64,
            "chat": {
                "id": "7200999",
                "oc": "oc_chat_events_1",
                "kind": "group",
                "name": "Group One",
                "external": false,
                "member_count": 5,
                "bot_count": 1,
                "avatar_ref": "a.c.7200999.v1_new_ava"
            }
        }));
        st.broadcast_change(json!({
            "kind": "chat",
            "op": "update",
            "at_ms": 1_730_000_052_000_i64,
            "chat": "7200999"
        }));
    }

    // 3. Hydrated `op: "update"` carrying a changed `avatar_ref` DOES emit `AvatarChanged` without `chats.get`.
    gw.state.lock().await.broadcast_change(json!({
        "kind": "chat",
        "op": "update",
        "at_ms": 1_730_000_053_000_i64,
        "chat": {
            "id": "7200999",
            "oc": "oc_chat_events_1",
            "kind": "group",
            "name": "Group One",
            "external": false,
            "member_count": 5,
            "bot_count": 1,
            "avatar_ref": "a.c.7200999.v2_feed_ava"
        }
    }));
    let ev2 = next_event(&mut rx, |e| matches!(e, InboundEvent::SpaceUpdated(_))).await;
    let InboundEvent::SpaceUpdated(s2) = ev2 else { unreachable!() };
    assert_eq!(s2.change, steve_channel_api::SpaceChangeKind::AvatarChanged);
    assert_eq!(
        s2.metadata.as_ref().and_then(|m| m.avatar_asset_id.as_ref()).map(|a| a.as_str()),
        Some("a.c.7200999.v2_feed_ava")
    );
    let calls_after = gw.state.lock().await.rpc_calls.iter().filter(|(m, _)| m == "chats.get").count();
    assert_eq!(calls_after, calls_before, "noisy chat updates must never issue extra chats.get RPCs");

    // 4. `op: "delete"` emits `SpaceChangeKind::Left`.
    gw.state.lock().await.broadcast_change(json!({
        "kind": "chat",
        "op": "delete",
        "at_ms": 1_730_000_054_000_i64,
        "chat": "7200999"
    }));
    let ev3 = next_event(&mut rx, |e| matches!(e, InboundEvent::SpaceUpdated(_))).await;
    let InboundEvent::SpaceUpdated(s3) = ev3 else { unreachable!() };
    assert_eq!(s3.space_id.as_str(), "oc_chat_events_1");
    assert_eq!(s3.change, steve_channel_api::SpaceChangeKind::Left);
    assert!(s3.metadata.is_none());

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn self_sender_carries_same_union_id_as_hello_self_principal() {
    use steve_channel_api::{HistoryReq, IdentityKey, IdentityKeyKind};

    let dir = tempfile::tempdir().unwrap();
    let gw = MockGateway::start(GatewayState::full()).await;
    {
        let mut st = gw.state.lock().await;
        // Backfill message where gateway `to_user()` omits `union_id` on `sender`.
        st.messages.insert(
            "7200000000000000901".to_string(),
            json!({
                "id": "7200000000000000901",
                "om": "om_backfill_self_901",
                "chat": SPACE_ID,
                "sender": { "id": ME, "name": "Ada", "kind": "user" },
                "created_ms": 1_730_000_090_000_i64,
                "content": { "type": "text", "text": "backfill from self without union_id" }
            }),
        );
    }

    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);
    let hello = driver.hello().await.unwrap();

    // Verify openlark v0.3.3 realm derivation from tenant_id (`acme` -> `lark-acme`)
    // and self_principal keys carried on ChannelHello.
    assert_eq!(hello.realm.as_str(), "lark-acme");
    let expected_union = IdentityKey::new(IdentityKeyKind::UnionId, "on_self_100");
    let expected_email = IdentityKey::new(IdentityKeyKind::Email, "ada@acme.example");
    assert!(
        hello.self_principal.cross_app_keys.contains(&expected_union),
        "hello.self_principal must carry union_id: {:?}",
        hello.self_principal.cross_app_keys
    );

    let (_sub, mut rx) = driver.subscribe(SubscribeReq { from: SubscribeFrom::Now }).await.unwrap();
    {
        let mut st = gw.state.lock().await;
        // 1. Realtime owner message whose wire sender omits `union_id`.
        st.broadcast_change(json!({
            "kind": "message",
            "op": "upsert",
            "chat": SPACE_ID,
            "mine": true,
            "at_ms": 1_730_000_091_000_i64,
            "message": {
                "id": "7200000000000000902",
                "om": "om_realtime_self_902",
                "chat": SPACE_ID,
                "sender": { "id": ME, "name": "Ada", "kind": "user" },
                "created_ms": 1_730_000_091_000_i64,
                "content": { "type": "text", "text": "realtime from self without union_id" }
            }
        }));
        // 2. Non-self peer sharing identical display_name ("Ada") must NOT inherit self UnionId.
        st.broadcast_change(json!({
            "kind": "message",
            "op": "upsert",
            "chat": SPACE_ID,
            "mine": false,
            "at_ms": 1_730_000_092_000_i64,
            "message": {
                "id": "7200000000000000903",
                "om": "om_realtime_peer_903",
                "chat": SPACE_ID,
                "sender": { "id": PEER, "name": "Ada", "kind": "user" },
                "created_ms": 1_730_000_092_000_i64,
                "content": { "type": "text", "text": "peer sharing display name" }
            }
        }));
        // 3. Realtime owner message edit (`editor`) omitting `union_id`.
        st.broadcast_change(json!({
            "kind": "message",
            "op": "update",
            "chat": SPACE_ID,
            "mine": true,
            "edited_ms": 1_730_000_093_500_i64,
            "at_ms": 1_730_000_093_500_i64,
            "message": {
                "id": "7200000000000000902",
                "om": "om_realtime_self_902",
                "chat": SPACE_ID,
                "sender": { "id": ME, "name": "Ada", "kind": "user" },
                "created_ms": 1_730_000_091_000_i64,
                "edited_ms": 1_730_000_093_500_i64,
                "content": { "type": "text", "text": "edited from self" }
            }
        }));
        // 4. Realtime owner reaction (`actor`) omitting `union_id`.
        st.broadcast_change(json!({
            "kind": "reaction",
            "op": "upsert",
            "message_id": "7200000000000000903",
            "chat": SPACE_ID,
            "mine": true,
            "at_ms": 1_730_000_094_000_i64,
            "reaction": {
                "action": "add",
                "emoji": "THUMBSUP",
                "user": { "id": ME, "kind": "user" },
                "at_ms": 1_730_000_094_000_i64,
                "mine": true,
                "auto": false
            }
        }));
    }

    let ev_self = next_event(&mut rx, |e| {
        matches!(e, InboundEvent::MessageCreated(m) if m.locator.source_id.as_ref().map(|s| s.as_str()) == Some("7200000000000000902"))
    })
    .await;
    let InboundEvent::MessageCreated(m_self) = ev_self else { unreachable!() };
    assert!(
        m_self.sender.cross_app_keys.contains(&expected_union),
        "realtime owner MessageCreated.sender must carry hello self UnionId, got {:?}",
        m_self.sender.cross_app_keys
    );
    assert!(
        m_self.sender.cross_app_keys.contains(&expected_email),
        "realtime owner MessageCreated.sender must carry hello self Email, got {:?}",
        m_self.sender.cross_app_keys
    );

    let ev_peer = next_event(&mut rx, |e| {
        matches!(e, InboundEvent::MessageCreated(m) if m.locator.source_id.as_ref().map(|s| s.as_str()) == Some("7200000000000000903"))
    })
    .await;
    let InboundEvent::MessageCreated(m_peer) = ev_peer else { unreachable!() };
    assert!(
        !m_peer.sender.cross_app_keys.contains(&expected_union),
        "non-self peer with matching display name must NEVER inherit owner UnionId"
    );
    assert!(
        !m_peer.sender.cross_app_keys.contains(&expected_email),
        "non-self peer with matching display name must NEVER inherit owner Email"
    );

    let ev_edit = next_event(&mut rx, |e| matches!(e, InboundEvent::MessageEdited(_))).await;
    let InboundEvent::MessageEdited(edit) = ev_edit else { unreachable!() };
    let editor = edit.editor.as_ref().expect("owner MessageEdited must include editor");
    assert!(
        editor.cross_app_keys.contains(&expected_union),
        "owner MessageEdited.editor must carry hello self UnionId, got {:?}",
        editor.cross_app_keys
    );

    let ev_rx = next_event(&mut rx, |e| matches!(e, InboundEvent::ReactionChanged(_))).await;
    let InboundEvent::ReactionChanged(rct) = ev_rx else { unreachable!() };
    assert!(
        rct.actor.cross_app_keys.contains(&expected_union),
        "owner ReactionChanged.actor must carry hello self UnionId, got {:?}",
        rct.actor.cross_app_keys
    );

    // 5. History backfill event for owner message omitting `union_id`.
    let hist = driver
        .list_history(HistoryReq {
            space_id: common::SPACE_OC_ID.into(),
            from_ms: TimestampMs::new(1_730_000_089_000),
            to_ms: TimestampMs::new(1_730_000_091_000),
            limit: 10,
            order: HistoryOrder::Asc,
            page_token: None,
        })
        .await
        .unwrap();
    let backfill_self = hist
        .messages
        .iter()
        .find(|m| m.locator.source_id.as_ref().map(|s| s.as_str()) == Some("7200000000000000901"))
        .expect("backfill message present");
    assert!(
        backfill_self.sender.cross_app_keys.contains(&expected_union),
        "backfill owner MessageCreated.sender must carry hello self UnionId, got {:?}",
        backfill_self.sender.cross_app_keys
    );

    let _ = stop_tx.send(true);
}
