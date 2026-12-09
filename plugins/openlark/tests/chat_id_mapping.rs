//! Production-shaped integration tests for `oc_` <-> gateway numeric chat ID mapping (`Infranite/steve-extensions#16`).

mod common;

use std::collections::HashMap;
use std::time::Duration;

use serde_json::{Value, json};
use steve_channel_api::{
    AccountMode, AckBatchReq, ActorOrigin, ChannelDriver, ChannelError, ChannelErrorCode, DeleteReason, EmojiRef,
    GapScope, GetMessagesReq, HistoryOrder, HistoryReq, IdempotencyKey, InboundEvent, MemberListReq, MessageContent,
    MessageLocator, OutboundTarget, ProfileCallReq, RawJson, ReactionOp, RemoteSpaceId, SearchReq, SendMessageReq,
    SpaceListReq, SpaceMetadata, StreamGapReason, SubscribeFrom, SubscribeReq, SystemNoticeEvent, SystemNoticeKind,
    ThreadHistoryReq, ThreadId, ThreadTarget, TimestampMs,
};
use steve_channel_conformance::ConformanceHarness;
use steve_plugin_openlark::chat_map::CHAT_MAP_FILE;
use steve_plugin_openlark::driver::OpenLarkDriver;
use steve_plugin_openlark::store;
use tokio::sync::watch;

use common::{GatewayFault, GatewayState, ME, MockGateway, PEER};

const GRP_INT: &str = "7312345678901234567";
const GRP_OC: &str = "oc_a1b2c3d4e5f60718293a4b5c6d7e8f90";
const TOP_INT: &str = "7323456789012345678";
const TOP_OC: &str = "oc_0f1e2d3c4b5a69788796a5b4c3d2e1f0";
const DM1_INT: &str = "7334567890123456789";
const DM2_INT: &str = "7345678901234567890";
const LEGACY_INT: &str = "7356789012345678901";
const LEGACY_OC: &str = "oc_11223344556677889900aabbccddeeff";

fn strict_state_with_prod_shapes() -> GatewayState {
    let mut st = GatewayState::full();
    st.strict_decimal_chat_ids = true;
    st.write_mode = Some("open".to_string());
    st.chats.clear();
    st.members.clear();

    st.chats.insert(
        GRP_INT.to_string(),
        json!({
            "id": GRP_INT,
            "oc": GRP_OC,
            "kind": "group",
            "name": "Engineering",
            "external": false,
            "member_count": 2,
            "bot_count": 1,
        }),
    );
    st.chats.insert(
        TOP_INT.to_string(),
        json!({
            "id": TOP_INT,
            "oc": TOP_OC,
            "kind": "topic",
            "name": "Release Topics",
            "external": false,
            "member_count": 2,
            "bot_count": 0,
        }),
    );
    st.chats.insert(
        DM1_INT.to_string(),
        json!({
            "id": DM1_INT,
            "kind": "p2p",
            "name": "Bob",
            "external": false,
            "member_count": 2,
            "bot_count": 0,
        }),
    );
    // Even if gateway unexpectedly attaches `oc` to a `p2p` chat, driver MUST keep 19-digit numeric id.
    st.chats.insert(
        DM2_INT.to_string(),
        json!({
            "id": DM2_INT,
            "oc": "oc_99999999999999999999999999999999",
            "kind": "p2p",
            "name": "Carol",
            "external": false,
            "member_count": 2,
            "bot_count": 0,
        }),
    );

    let default_members = vec![
        json!({ "id": ME, "name": "Ada", "kind": "user", "role": "owner" }),
        json!({ "id": PEER, "name": "Bob", "kind": "user", "role": "member" }),
    ];
    st.members.insert(GRP_INT.to_string(), default_members.clone());
    st.members.insert(TOP_INT.to_string(), default_members.clone());
    st.members.insert(DM1_INT.to_string(), default_members);
    st
}

async fn next_event<F, T>(
    driver: &OpenLarkDriver,
    rx: &mut tokio::sync::mpsc::Receiver<steve_channel_api::InboundBatch>,
    label: &str,
    mut pred: F,
) -> T
where
    F: FnMut(&InboundEvent) -> Option<T>,
{
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        let batch = tokio::time::timeout(rem, rx.recv())
            .await
            .unwrap_or_else(|_| panic!("timed out waiting for inbound event: {label}"))
            .expect("subscription stream closed");
        let ack_req = AckBatchReq { subscription: batch.subscription, seq: batch.seq };
        let mut matched = None;
        for env in batch.events {
            if matched.is_none() {
                matched = pred(&env.payload);
            }
        }
        driver.ack(ack_req).await.unwrap();
        if let Some(found) = matched {
            return found;
        }
    }
}

#[tokio::test]
async fn inbound_events_resolve_oc_for_groups_and_topics_and_keep_numeric_for_dms() {
    let dir = tempfile::tempdir().unwrap();
    let gw = MockGateway::start(strict_state_with_prod_shapes()).await;
    let harness = gw.harness();
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);
    let _ = driver.hello().await.unwrap();
    gw.wait_for_subscribe_gen(0).await;
    let (_sub, mut rx) = driver.subscribe(SubscribeReq { from: SubscribeFrom::Now }).await.unwrap();

    // 1. Group message with thread + reply_to resolves to `GRP_OC` everywhere on the event.
    let grp_internal = RemoteSpaceId::from(GRP_INT);
    let root_loc = harness.inject_peer_message(&grp_internal, MessageContent::plain("thread root"), None, None).await;
    let root_id = root_loc.source_id.clone().unwrap();
    let ev_root = next_event(&driver, &mut rx, "ev_root", |e| match e {
        InboundEvent::MessageCreated(m) if m.locator.source_id.as_ref() == Some(&root_id) => Some(m.clone()),
        _ => None,
    })
    .await;
    assert_eq!(ev_root.locator.space_id.as_str(), GRP_OC);

    let child_loc = harness
        .inject_peer_message(
            &grp_internal,
            MessageContent::plain("threaded reply"),
            Some(ThreadId::from(root_id.as_str())),
            Some(MessageLocator::from_source(GRP_INT, root_id.as_str())),
        )
        .await;
    let child_id = child_loc.source_id.clone().unwrap();
    let ev_child = next_event(&driver, &mut rx, "ev_child", |e| match e {
        InboundEvent::MessageCreated(m) if m.locator.source_id.as_ref() == Some(&child_id) => Some(m.clone()),
        _ => None,
    })
    .await;
    assert_eq!(ev_child.locator.space_id.as_str(), GRP_OC);
    assert_eq!(ev_child.root_locator.as_ref().unwrap().space_id.as_str(), GRP_OC);
    assert_eq!(ev_child.reply_to.as_ref().unwrap().space_id.as_str(), GRP_OC);

    // 2. Topic group inbound message & system notice resolve to `TOP_OC`.
    let top_internal = RemoteSpaceId::from(TOP_INT);
    let top_loc = harness.inject_peer_message(&top_internal, MessageContent::plain("topic hello"), None, None).await;
    let ev_top = next_event(&driver, &mut rx, "ev_top", |e| match e {
        InboundEvent::MessageCreated(m) if m.locator.source_id == top_loc.source_id => Some(m.clone()),
        _ => None,
    })
    .await;
    assert_eq!(ev_top.locator.space_id.as_str(), TOP_OC);

    assert!(
        harness
            .inject_system_notice(SystemNoticeEvent {
                space_id: top_internal.clone(),
                thread_id: None,
                notice_kind: SystemNoticeKind::SpaceRenamed,
                content: MessageContent::plain("Forum renamed"),
                actor: None,
            })
            .await
    );
    let ev_notice = next_event(&driver, &mut rx, "ev_notice", |e| match e {
        InboundEvent::SystemNotice(n) => Some(n.clone()),
        _ => None,
    })
    .await;
    assert_eq!(ev_notice.space_id.as_str(), TOP_OC);

    // 3. Reaction, update, recall, and stream gap on group all emit `GRP_OC`.
    assert!(
        harness
            .inject_reaction(
                MessageLocator::from_source(GRP_INT, root_id.as_str()),
                EmojiRef::Unicode { glyph: "👍".into() },
                ReactionOp::Add,
                false,
            )
            .await
    );
    let ev_rx = next_event(&driver, &mut rx, "ev_rx", |e| match e {
        InboundEvent::ReactionChanged(r) => Some(r.clone()),
        _ => None,
    })
    .await;
    assert_eq!(ev_rx.target.space_id.as_str(), GRP_OC);

    harness
        .inject_peer_edit(MessageLocator::from_source(GRP_INT, root_id.as_str()), MessageContent::plain("edited"))
        .await;
    let ev_edit = next_event(&driver, &mut rx, "ev_edit", |e| match e {
        InboundEvent::MessageEdited(ed) => Some(ed.clone()),
        _ => None,
    })
    .await;
    assert_eq!(ev_edit.target.space_id.as_str(), GRP_OC);

    harness
        .inject_peer_delete(MessageLocator::from_source(GRP_INT, child_id.as_str()), DeleteReason::RecalledBySender)
        .await;
    let ev_del = next_event(&driver, &mut rx, "ev_del", |e| match e {
        InboundEvent::MessageDeleted(d) => Some(d.clone()),
        _ => None,
    })
    .await;
    assert_eq!(ev_del.target.space_id.as_str(), GRP_OC);

    // 4. 1:1 DMs (`p2p`) stay on 19-digit numeric gateway ids even if gateway returns `oc`.
    for dm_id in [DM1_INT, DM2_INT] {
        let loc =
            harness.inject_peer_message(&RemoteSpaceId::from(dm_id), MessageContent::plain("dm hi"), None, None).await;
        let ev_dm = next_event(&driver, &mut rx, "ev_dm", |e| match e {
            InboundEvent::MessageCreated(m) if m.locator.source_id == loc.source_id => Some(m.clone()),
            _ => None,
        })
        .await;
        assert_eq!(ev_dm.locator.space_id.as_str(), dm_id);
    }

    assert!(
        harness
            .inject_stream_gap(
                StreamGapReason::UpstreamReconnect,
                GapScope::List { spaces: vec![RemoteSpaceId::from(GRP_INT), RemoteSpaceId::from(DM1_INT)] },
                TimestampMs::new(1_000),
                TimestampMs::new(2_000),
            )
            .await
    );
    let ev_gap = next_event(&driver, &mut rx, "ev_gap", |e| match e {
        InboundEvent::StreamGap(g) => Some(g.clone()),
        _ => None,
    })
    .await;
    assert_eq!(
        ev_gap.affected_spaces,
        GapScope::List { spaces: vec![RemoteSpaceId::from(GRP_OC), RemoteSpaceId::from(DM1_INT)] }
    );

    // Persisted `chats.json` stores ONLY non-DM `internal -> oc_` entries.
    let on_disk: HashMap<String, String> = store::read_json(&dir.path().join(CHAT_MAP_FILE)).unwrap();
    assert_eq!(on_disk.get(GRP_INT).map(String::as_str), Some(GRP_OC));
    assert_eq!(on_disk.get(TOP_INT).map(String::as_str), Some(TOP_OC));
    assert!(!on_disk.contains_key(DM1_INT));
    assert!(!on_disk.contains_key(DM2_INT));

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn cold_oc_space_calls_resolve_to_decimal_ids_and_attribute_echoes() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = strict_state_with_prod_shapes();
    // Pre-seed one historical message in group and topic for history/get_messages/search.
    let base_ts = TimestampMs::now_utc().as_i64() - 10_000;
    state.messages.insert(
        "7200000000000000101".to_string(),
        json!({
            "id": "7200000000000000101",
            "om": "om_grp_hist_1",
            "chat": GRP_INT,
            "sender": { "id": PEER, "name": "Bob", "kind": "user" },
            "created_ms": base_ts,
            "content": { "type": "text", "text": "deploy checklist alpha" },
        }),
    );
    state.messages.insert(
        "7200000000000000201".to_string(),
        json!({
            "id": "7200000000000000201",
            "chat": TOP_INT,
            "root": "7200000000000000200",
            "thread": "7200000000000000200",
            "sender": { "id": PEER, "name": "Bob", "kind": "user" },
            "created_ms": base_ts + 500,
            "content": { "type": "text", "text": "topic reply item" },
        }),
    );
    state.messages.insert(
        "7200000000000000301".to_string(),
        json!({
            "id": "7200000000000000301",
            "chat": DM1_INT,
            "sender": { "id": PEER, "name": "Bob", "kind": "user" },
            "created_ms": base_ts + 1_000,
            "content": { "type": "text", "text": "dm history" },
        }),
    );

    let gw = MockGateway::start(state).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);
    let hello = driver.hello().await.unwrap();
    gw.wait_for_subscribe_gen(0).await;
    let (_sub, mut rx) = driver.subscribe(SubscribeReq { from: SubscribeFrom::Now }).await.unwrap();

    // 1. Cold `get_space(GRP_OC)` resolves in a single `chats.resolve` RPC without redundant `chats.get`.
    let meta = driver.get_space(&RemoteSpaceId::from(GRP_OC)).await.unwrap();
    assert_eq!(meta.space_id.as_str(), GRP_OC);
    assert_eq!(meta.shared_space_key.as_deref(), Some(GRP_OC));
    {
        let calls = &gw.state.lock().await.rpc_calls;
        assert_eq!(calls.iter().filter(|(m, _)| m == "chats.resolve").count(), 1);
        assert_eq!(calls.iter().filter(|(m, _)| m == "chats.get").count(), 0);
    }

    // 2. Sending to `GRP_OC` translates to 19-digit `GRP_INT`, returns `GRP_OC` receipt, and attributes plugin echo!
    let receipt = driver
        .send_message(SendMessageReq {
            idempotency_key: IdempotencyKey::new("idem-oc-send-1"),
            expected_sender: hello.self_principal.id.clone(),
            expected_mode: AccountMode::DelegatedUser,
            target: OutboundTarget::main_timeline(GRP_OC),
            content: MessageContent::plain("hello oc group"),
            silent: false,
            suppress_link_previews: false,
        })
        .await
        .unwrap();
    assert_eq!(receipt.locator.space_id.as_str(), GRP_OC);

    let echo = next_event(&driver, &mut rx, "echo", |e| match e {
        InboundEvent::MessageCreated(m) if m.locator.source_id == receipt.locator.source_id => Some(m.clone()),
        _ => None,
    })
    .await;
    assert_eq!(echo.locator.space_id.as_str(), GRP_OC);
    assert_eq!(
        echo.actor_origin,
        ActorOrigin::SelfViaPlugin { idempotency_key: Some(IdempotencyKey::new("idem-oc-send-1")) },
        "outbound send to oc_ MUST match inbound gateway echo queued under internal decimal id"
    );

    // 2b. Threaded reply targeting `GRP_OC` via `messages.reply` also attributes `SelfViaPlugin`.
    let reply_receipt = driver
        .send_message(SendMessageReq {
            idempotency_key: IdempotencyKey::new("idem-oc-reply-1"),
            expected_sender: hello.self_principal.id.clone(),
            expected_mode: AccountMode::DelegatedUser,
            target: OutboundTarget {
                space_id: GRP_OC.into(),
                thread: ThreadTarget::StartFromMessage { locator: receipt.locator.clone() },
                reply_to: None,
                broadcast_to_space: false,
            },
            content: MessageContent::plain("threaded oc reply"),
            silent: false,
            suppress_link_previews: false,
        })
        .await
        .unwrap();
    assert_eq!(reply_receipt.locator.space_id.as_str(), GRP_OC);
    let reply_echo = next_event(&driver, &mut rx, "reply_echo", |e| match e {
        InboundEvent::MessageCreated(m) if m.locator.source_id == reply_receipt.locator.source_id => Some(m.clone()),
        _ => None,
    })
    .await;
    assert_eq!(reply_echo.locator.space_id.as_str(), GRP_OC);
    assert_eq!(
        reply_echo.actor_origin,
        ActorOrigin::SelfViaPlugin { idempotency_key: Some(IdempotencyKey::new("idem-oc-reply-1")) }
    );

    // 3. `list_history`, `list_thread_messages`, `list_members`, `search_messages`, `get_messages` with `oc_`.
    let hist = driver
        .list_history(HistoryReq {
            space_id: GRP_OC.into(),
            from_ms: TimestampMs::new(base_ts - 1_000),
            to_ms: TimestampMs::new(base_ts + 60_000),
            limit: 10,
            order: HistoryOrder::Asc,
            page_token: None,
        })
        .await
        .unwrap();
    assert!(!hist.messages.is_empty());
    assert!(hist.messages.iter().all(|m| m.locator.space_id.as_str() == GRP_OC));

    // Topic `oc_` starts cold and triggers one `chats.resolve` -> sends `TOP_INT` to gateway.
    let th_hist = driver
        .list_thread_messages(ThreadHistoryReq {
            space_id: TOP_OC.into(),
            thread_id: ThreadId::from("7200000000000000200"),
            limit: 10,
            order: HistoryOrder::Asc,
            page_token: None,
        })
        .await
        .unwrap();
    assert_eq!(th_hist.messages.len(), 1);
    assert_eq!(th_hist.messages[0].locator.space_id.as_str(), TOP_OC);

    let members = driver
        .list_members(MemberListReq { space_id: GRP_OC.into(), page_token: None, limit: Some(10) })
        .await
        .unwrap();
    assert_eq!(members.members.len(), 2);

    let search = driver
        .search_messages(SearchReq {
            query: "deploy checklist".into(),
            space_id: Some(GRP_OC.into()),
            sender: None,
            from_ms: None,
            to_ms: None,
            limit: 10,
            page_token: None,
        })
        .await
        .unwrap();
    assert_eq!(search.messages.len(), 1);
    assert_eq!(search.messages[0].locator.space_id.as_str(), GRP_OC);

    let got = driver
        .get_messages(GetMessagesReq { locators: vec![MessageLocator::from_source(GRP_OC, "7200000000000000101")] })
        .await
        .unwrap();
    assert_eq!(got[0].as_ref().unwrap().locator.space_id.as_str(), GRP_OC);

    // 4. DM operations accept and return 19-digit numeric id.
    let dm_meta = driver.get_space(&RemoteSpaceId::from(DM1_INT)).await.unwrap();
    assert_eq!(dm_meta.space_id.as_str(), DM1_INT);
    let dm_hist = driver
        .list_history(HistoryReq {
            space_id: DM1_INT.into(),
            from_ms: TimestampMs::new(base_ts - 1_000),
            to_ms: TimestampMs::new(base_ts + 60_000),
            limit: 10,
            order: HistoryOrder::Asc,
            page_token: None,
        })
        .await
        .unwrap();
    assert_eq!(dm_hist.messages.len(), 1);
    assert_eq!(dm_hist.messages[0].locator.space_id.as_str(), DM1_INT);

    // 5. `list_spaces` returns canonical ids (`oc_` for group/topic, numeric for DM).
    let spaces = driver.list_spaces(SpaceListReq { page_token: None, limit: Some(20) }).await.unwrap();
    let by_name: HashMap<String, SpaceMetadata> = spaces.spaces.into_iter().map(|s| (s.name.clone(), s)).collect();
    assert_eq!(by_name["Engineering"].space_id.as_str(), GRP_OC);
    assert_eq!(by_name["Release Topics"].space_id.as_str(), TOP_OC);
    assert_eq!(by_name["Bob"].space_id.as_str(), DM1_INT);
    assert_eq!(by_name["Carol"].space_id.as_str(), DM2_INT);

    // Verify every gateway RPC with a `chat` param used strictly decimal IDs, and `chats.resolve` only ran once per oc.
    let calls = gw.state.lock().await.rpc_calls.clone();
    assert_eq!(calls.iter().filter(|(m, _)| m == "chats.resolve").count(), 2);
    for (method, params) in &calls {
        if matches!(
            method.as_str(),
            "chats.get" | "chats.members" | "messages.history" | "messages.send" | "search.messages"
        ) && let Some(chat) = params.get("chat").and_then(Value::as_str)
        {
            assert!(
                chat.bytes().all(|b| b.is_ascii_digit()),
                "gateway {method} received non-decimal chat param {chat:?}"
            );
        }
    }

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn single_flight_coalesces_concurrent_chats_get_and_chats_resolve() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = strict_state_with_prod_shapes();
    state.chats_get_delay = Some(Duration::from_millis(60));
    state.chats_resolve_delay = Some(Duration::from_millis(60));
    let gw = MockGateway::start(state).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);
    let _ = driver.hello().await.unwrap();

    // 5 concurrent cold `get_space` calls by internal id coalesce to 1 `chats.get`.
    let grp_id = RemoteSpaceId::from(GRP_INT);
    let results_get = futures::future::join_all((0..5).map(|_| driver.get_space(&grp_id))).await;
    for res in results_get {
        assert_eq!(res.unwrap().space_id.as_str(), GRP_OC);
    }

    // 5 concurrent cold `get_space` calls by `oc_` id coalesce to 1 `chats.resolve` (and 0 extra `chats.get`).
    let top_id = RemoteSpaceId::from(TOP_OC);
    let results_resolve = futures::future::join_all((0..5).map(|_| driver.get_space(&top_id))).await;
    for res in results_resolve {
        assert_eq!(res.unwrap().space_id.as_str(), TOP_OC);
    }

    let calls = &gw.state.lock().await.rpc_calls;
    assert_eq!(calls.iter().filter(|(m, p)| m == "chats.get" && p["chat"] == GRP_INT).count(), 1);
    assert_eq!(calls.iter().filter(|(m, p)| m == "chats.resolve" && p["oc"] == TOP_OC).count(), 1);
    assert_eq!(calls.iter().filter(|(m, p)| m == "chats.get" && p["chat"] == TOP_INT).count(), 0);

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn missing_oc_and_transient_chats_get_fault_do_not_pin_group_to_numeric_id() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = strict_state_with_prod_shapes();
    // Group starts with `oc: None` (e.g. upstream cursor/fetch miss); topic fails its first `chats.get`.
    state.chats.insert(
        GRP_INT.to_string(),
        json!({
            "id": GRP_INT,
            "kind": "group",
            "name": "Pending OC",
            "external": false,
        }),
    );
    state.chats_get_faults.push_back(GatewayFault { code: "upstream".into(), ..GatewayFault::default() });

    let gw = MockGateway::start(state).await;
    let harness = gw.harness();
    let mut settings = gw.settings(dir.path());
    settings.timing.oc_miss_retry = Duration::from_millis(80);
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(settings, stop_rx);
    let _ = driver.hello().await.unwrap();
    gw.wait_for_subscribe_gen(0).await;
    let (_sub, mut rx) = driver.subscribe(SubscribeReq { from: SubscribeFrom::Now }).await.unwrap();

    // Part A: Transient `chats.get` RPC error emits numeric id temporarily, without persisting, then recovers immediately.
    let err_msg = harness
        .inject_peer_message(&RemoteSpaceId::from(TOP_INT), MessageContent::plain("during fault"), None, None)
        .await;
    let ev1 = next_event(&driver, &mut rx, "ev1", |e| match e {
        InboundEvent::MessageCreated(m) if m.locator.source_id == err_msg.source_id => Some(m.clone()),
        _ => None,
    })
    .await;
    assert_eq!(ev1.locator.space_id.as_str(), TOP_INT);
    assert!(store::read_json::<HashMap<String, String>>(&dir.path().join(CHAT_MAP_FILE)).is_none());

    let recovered_msg = harness
        .inject_peer_message(&RemoteSpaceId::from(TOP_INT), MessageContent::plain("after fault clears"), None, None)
        .await;
    let ev2 = next_event(&driver, &mut rx, "ev2", |e| match e {
        InboundEvent::MessageCreated(m) if m.locator.source_id == recovered_msg.source_id => Some(m.clone()),
        _ => None,
    })
    .await;
    assert_eq!(ev2.locator.space_id.as_str(), TOP_OC);

    // Part B: `oc: None` emits numeric id without writing `GRP_INT` into `chats.json`, then promotes once `oc` appears.
    let miss_msg = harness
        .inject_peer_message(&RemoteSpaceId::from(GRP_INT), MessageContent::plain("before oc known"), None, None)
        .await;
    let ev3 = next_event(&driver, &mut rx, "ev3", |e| match e {
        InboundEvent::MessageCreated(m) if m.locator.source_id == miss_msg.source_id => Some(m.clone()),
        _ => None,
    })
    .await;
    assert_eq!(ev3.locator.space_id.as_str(), GRP_INT);
    let persisted_mid: HashMap<String, String> = store::read_json(&dir.path().join(CHAT_MAP_FILE)).unwrap();
    assert!(!persisted_mid.contains_key(GRP_INT), "missing oc MUST NOT pin group in chats.json");

    // Populate `oc` on gateway and wait past `oc_miss_retry`.
    gw.state.lock().await.chats.insert(
        GRP_INT.to_string(),
        json!({
            "id": GRP_INT,
            "oc": GRP_OC,
            "kind": "group",
            "name": "Pending OC",
            "external": false,
        }),
    );
    tokio::time::sleep(Duration::from_millis(120)).await;

    let retry_msg = harness
        .inject_peer_message(&RemoteSpaceId::from(GRP_INT), MessageContent::plain("after oc appears"), None, None)
        .await;
    let ev4 = next_event(&driver, &mut rx, "ev4", |e| match e {
        InboundEvent::MessageCreated(m) if m.locator.source_id == retry_msg.source_id => Some(m.clone()),
        _ => None,
    })
    .await;
    assert_eq!(ev4.locator.space_id.as_str(), GRP_OC);

    let persisted_after: HashMap<String, String> = store::read_json(&dir.path().join(CHAT_MAP_FILE)).unwrap();
    assert_eq!(persisted_after.get(GRP_INT).map(String::as_str), Some(GRP_OC));
    assert_eq!(persisted_after.get(TOP_INT).map(String::as_str), Some(TOP_OC));

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn persisted_mapping_reloads_on_restart_and_ignores_legacy_numeric_entries() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = strict_state_with_prod_shapes();
    state.chats.insert(
        LEGACY_INT.to_string(),
        json!({
            "id": LEGACY_INT,
            "oc": LEGACY_OC,
            "kind": "group",
            "name": "Upgraded Legacy Group",
        }),
    );
    let gw = MockGateway::start(state).await;
    let harness = gw.harness();

    // First run learns and persists `GRP_INT -> GRP_OC`.
    let (stop1_tx, stop1_rx) = watch::channel(false);
    let driver1 = OpenLarkDriver::start(gw.settings(dir.path()), stop1_rx);
    let _ = driver1.hello().await.unwrap();
    gw.wait_for_subscribe_gen(0).await;
    let _ = driver1.get_space(&RemoteSpaceId::from(GRP_OC)).await.unwrap();
    let _ = stop1_tx.send(true);
    drop(driver1);

    // Inject a legacy poisoned `numeric -> numeric` entry into `chats.json` before restart.
    let map_path = dir.path().join(CHAT_MAP_FILE);
    let mut disk: HashMap<String, String> = store::read_json(&map_path).unwrap();
    disk.insert(LEGACY_INT.to_string(), LEGACY_INT.to_string());
    store::write_json(&map_path, &disk).unwrap();

    // Clear RPC trace and restart driver on the same data directory.
    let sub_before_restart = gw.current_subscribe_gen();
    gw.state.lock().await.rpc_calls.clear();
    let (stop2_tx, stop2_rx) = watch::channel(false);
    let driver2 = OpenLarkDriver::start(gw.settings(dir.path()), stop2_rx);
    gw.wait_for_subscribe_gen(sub_before_restart).await;
    let hello2 = driver2.hello().await.unwrap();
    let (_sub, mut rx) = driver2.subscribe(SubscribeReq { from: SubscribeFrom::Now }).await.unwrap();

    // Sending to `GRP_OC` hits persisted cache -> ZERO `chats.resolve` RPCs!
    let receipt = driver2
        .send_message(SendMessageReq {
            idempotency_key: IdempotencyKey::new("idem-warm-restart"),
            expected_sender: hello2.self_principal.id,
            expected_mode: AccountMode::DelegatedUser,
            target: OutboundTarget::main_timeline(GRP_OC),
            content: MessageContent::plain("warm send"),
            silent: false,
            suppress_link_previews: false,
        })
        .await
        .unwrap();
    assert_eq!(receipt.locator.space_id.as_str(), GRP_OC);

    let echo = next_event(&driver2, &mut rx, "echo", |e| match e {
        InboundEvent::MessageCreated(m) if m.locator.source_id == receipt.locator.source_id => Some(m.clone()),
        _ => None,
    })
    .await;
    assert_eq!(echo.locator.space_id.as_str(), GRP_OC);

    // Inbound message for legacy poisoned group ignores numeric disk entry and resolves `LEGACY_OC`.
    let leg_loc = harness
        .inject_peer_message(&RemoteSpaceId::from(LEGACY_INT), MessageContent::plain("legacy msg"), None, None)
        .await;
    let ev_leg = next_event(&driver2, &mut rx, "ev_leg", |e| match e {
        InboundEvent::MessageCreated(m) if m.locator.source_id == leg_loc.source_id => Some(m.clone()),
        _ => None,
    })
    .await;
    assert_eq!(ev_leg.locator.space_id.as_str(), LEGACY_OC);

    let calls = &gw.state.lock().await.rpc_calls;
    assert_eq!(calls.iter().filter(|(m, _)| m == "chats.resolve").count(), 0);
    assert_eq!(calls.iter().filter(|(m, p)| m == "chats.get" && p["chat"] == GRP_INT).count(), 0);
    assert_eq!(calls.iter().filter(|(m, p)| m == "chats.get" && p["chat"] == LEGACY_INT).count(), 1);

    let _ = stop2_tx.send(true);
}

#[tokio::test]
async fn unnamed_spaces_return_empty_name_and_malformed_or_unknown_oc_fail_honestly() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = strict_state_with_prod_shapes();
    state.chats.insert(
        GRP_INT.to_string(),
        json!({
            "id": GRP_INT,
            "oc": GRP_OC,
            "kind": "group",
        }),
    );
    state.chats.insert(
        TOP_INT.to_string(),
        json!({
            "id": TOP_INT,
            "oc": TOP_OC,
            "kind": "topic",
            "name": "   ",
        }),
    );
    let gw = MockGateway::start(state).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);
    let _ = driver.hello().await.unwrap();

    let gmeta = driver.get_space(&RemoteSpaceId::from(GRP_OC)).await.unwrap();
    assert_eq!(gmeta.name, "");
    assert_eq!(gmeta.space_id.as_str(), GRP_OC);

    let list = driver.list_spaces(SpaceListReq { page_token: None, limit: Some(10) }).await.unwrap();
    let top_meta = list.spaces.iter().find(|s| s.space_id.as_str() == TOP_OC).unwrap();
    assert_eq!(top_meta.name, "");

    let calls_before = gw.state.lock().await.rpc_calls.len();
    for bad_oc in ["oc_", "oc_bad-dash"] {
        let err = driver.get_space(&RemoteSpaceId::from(bad_oc)).await.unwrap_err();
        assert_eq!(err.code, ChannelErrorCode::InvalidRequest, "expected InvalidRequest for {bad_oc}");
    }
    assert_eq!(
        gw.state.lock().await.rpc_calls.len(),
        calls_before,
        "malformed oc_ must fail locally before hitting gateway"
    );

    let missing_err = driver.get_space(&RemoteSpaceId::from("oc_ffffffffffffffffffffffffffffffff")).await.unwrap_err();
    assert_eq!(missing_err.code, ChannelErrorCode::SpaceNotFound);

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn group_quote_reply_keeps_root_locator_without_thread_id_while_topic_sets_both() {
    let dir = tempfile::tempdir().unwrap();
    let gw = MockGateway::start(strict_state_with_prod_shapes()).await;
    let harness = gw.harness();
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);
    let hello = driver.hello().await.unwrap();
    gw.wait_for_subscribe_gen(0).await;
    let (_sub, mut rx) = driver.subscribe(SubscribeReq { from: SubscribeFrom::Now }).await.unwrap();

    // 1. Nested group quote reply C -> B -> A via realtime push and history read.
    let grp_internal = RemoteSpaceId::from(GRP_INT);
    let grp_oc = RemoteSpaceId::from(GRP_OC);
    let loc_a = harness.inject_peer_message(&grp_internal, MessageContent::plain("msg a"), None, None).await;
    let id_a = loc_a.source_id.clone().unwrap().as_str().to_string();
    let _ = next_event(&driver, &mut rx, "msg_a", |e| match e {
        InboundEvent::MessageCreated(m) if m.locator.source_id.as_ref().map(|s| s.as_str()) == Some(id_a.as_str()) => {
            Some(m.clone())
        }
        _ => None,
    })
    .await;

    let loc_b = harness.inject_peer_quote_reply(&grp_internal, MessageContent::plain("reply b"), &id_a, &id_a).await;
    let id_b = loc_b.source_id.clone().unwrap().as_str().to_string();
    let ev_b = next_event(&driver, &mut rx, "msg_b", |e| match e {
        InboundEvent::MessageCreated(m) if m.locator.source_id.as_ref().map(|s| s.as_str()) == Some(id_b.as_str()) => {
            Some(m.clone())
        }
        _ => None,
    })
    .await;
    assert_eq!(ev_b.thread_id, None);
    assert_eq!(ev_b.root_locator, Some(MessageLocator::from_source(grp_oc.clone(), id_a.as_str())));
    assert_eq!(ev_b.reply_to, Some(MessageLocator::from_source(grp_oc.clone(), id_a.as_str())));

    let loc_c = harness.inject_peer_quote_reply(&grp_internal, MessageContent::plain("reply c"), &id_a, &id_b).await;
    let id_c = loc_c.source_id.clone().unwrap().as_str().to_string();
    let ev_c = next_event(&driver, &mut rx, "msg_c", |e| match e {
        InboundEvent::MessageCreated(m) if m.locator.source_id.as_ref().map(|s| s.as_str()) == Some(id_c.as_str()) => {
            Some(m.clone())
        }
        _ => None,
    })
    .await;
    assert_eq!(ev_c.thread_id, None);
    assert_eq!(ev_c.root_locator, Some(MessageLocator::from_source(grp_oc.clone(), id_a.as_str())));
    assert_eq!(ev_c.reply_to, Some(MessageLocator::from_source(grp_oc.clone(), id_b.as_str())));

    // 2. Reply to C on MainTimeline sends `in_thread: false`, returns `thread_id: None`, and keeps `root_locator = A`.
    let sent = driver
        .send_message(SendMessageReq {
            idempotency_key: IdempotencyKey::new("idem_quote_c"),
            expected_sender: hello.self_principal.id.clone(),
            expected_mode: AccountMode::DelegatedUser,
            target: OutboundTarget {
                space_id: grp_oc.clone(),
                thread: ThreadTarget::MainTimeline,
                reply_to: Some(MessageLocator::from_source(grp_oc.clone(), id_c.as_str())),
                broadcast_to_space: false,
            },
            content: MessageContent::plain("quote c"),
            silent: false,
            suppress_link_previews: false,
        })
        .await
        .unwrap();
    assert_eq!(sent.thread_id, None);
    let sent_id = sent.locator.source_id.clone().unwrap().as_str().to_string();

    {
        let st = gw.state.lock().await;
        let reply_call =
            st.rpc_calls.iter().rev().find(|(m, _)| m == "messages.reply").expect("expected messages.reply call");
        assert_eq!(reply_call.1["in_thread"], false);
        assert!(reply_call.1.get("thread").is_none_or(Value::is_null));
    }

    let grp_hist = driver
        .list_history(HistoryReq {
            space_id: grp_oc.clone(),
            from_ms: TimestampMs::new(0),
            to_ms: TimestampMs::new(TimestampMs::now_utc().as_i64() + 60_000),
            limit: 20,
            order: HistoryOrder::Asc,
            page_token: None,
        })
        .await
        .unwrap();
    let hist_c = grp_hist
        .messages
        .iter()
        .find(|m| m.locator.source_id.as_ref().map(|s| s.as_str()) == Some(id_c.as_str()))
        .expect("missing C in history");
    assert_eq!(hist_c.thread_id, None);
    assert_eq!(hist_c.root_locator, ev_c.root_locator);
    assert_eq!(hist_c.reply_to, ev_c.reply_to);

    let hist_sent = grp_hist
        .messages
        .iter()
        .find(|m| m.locator.source_id.as_ref().map(|s| s.as_str()) == Some(sent_id.as_str()))
        .expect("missing outbound quote in history");
    assert_eq!(hist_sent.thread_id, None);
    assert_eq!(hist_sent.root_locator, Some(MessageLocator::from_source(grp_oc.clone(), id_a.as_str())));
    assert_eq!(hist_sent.reply_to, Some(MessageLocator::from_source(grp_oc.clone(), id_c.as_str())));

    // 3. Native topic/thread sets both `thread_id` and `root_locator` identically across push and history.
    let top_internal = RemoteSpaceId::from(TOP_INT);
    let top_oc = RemoteSpaceId::from(TOP_OC);
    let top_root = harness.inject_peer_message(&top_internal, MessageContent::plain("topic root"), None, None).await;
    let id_troot = top_root.source_id.clone().unwrap().as_str().to_string();
    let top_child = harness
        .inject_peer_message(
            &top_internal,
            MessageContent::plain("topic child"),
            Some(ThreadId::from(id_troot.as_str())),
            Some(MessageLocator::from_source(TOP_INT, id_troot.as_str())),
        )
        .await;
    let id_tchild = top_child.source_id.clone().unwrap().as_str().to_string();
    let ev_tchild = next_event(&driver, &mut rx, "topic_child", |e| match e {
        InboundEvent::MessageCreated(m)
            if m.locator.source_id.as_ref().map(|s| s.as_str()) == Some(id_tchild.as_str()) =>
        {
            Some(m.clone())
        }
        _ => None,
    })
    .await;
    assert_eq!(ev_tchild.thread_id, Some(ThreadId::from(id_troot.as_str())));
    assert_eq!(ev_tchild.root_locator, Some(MessageLocator::from_source(top_oc.clone(), id_troot.as_str())));

    let top_hist = driver
        .list_history(HistoryReq {
            space_id: top_oc.clone(),
            from_ms: TimestampMs::new(0),
            to_ms: TimestampMs::new(TimestampMs::now_utc().as_i64() + 60_000),
            limit: 20,
            order: HistoryOrder::Asc,
            page_token: None,
        })
        .await
        .unwrap();
    let hist_tchild = top_hist
        .messages
        .iter()
        .find(|m| m.locator.source_id.as_ref().map(|s| s.as_str()) == Some(id_tchild.as_str()))
        .expect("missing topic child in history");
    assert_eq!(hist_tchild.thread_id, ev_tchild.thread_id);
    assert_eq!(hist_tchild.root_locator, ev_tchild.root_locator);

    let thread_sent = driver
        .send_message(SendMessageReq {
            idempotency_key: IdempotencyKey::new("idem_topic_reply"),
            expected_sender: hello.self_principal.id.clone(),
            expected_mode: AccountMode::DelegatedUser,
            target: OutboundTarget {
                space_id: top_oc.clone(),
                thread: ThreadTarget::Existing { thread_id: ThreadId::from(id_troot.as_str()) },
                reply_to: None,
                broadcast_to_space: false,
            },
            content: MessageContent::plain("topic reply"),
            silent: false,
            suppress_link_previews: false,
        })
        .await
        .unwrap();
    assert_eq!(thread_sent.thread_id, Some(ThreadId::from(id_troot.as_str())));
    {
        let st = gw.state.lock().await;
        let reply_call = st
            .rpc_calls
            .iter()
            .rev()
            .find(|(m, _)| m == "messages.reply")
            .expect("expected messages.reply call for topic");
        assert_eq!(reply_call.1["in_thread"], true);
        assert_eq!(reply_call.1["thread"], id_troot.as_str());
    }

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn workspace_ops_resolves_group_and_topic_oc_ids_and_keeps_dm_numeric() {
    fn raw_json(v: Value) -> RawJson {
        RawJson::from_str(&v.to_string()).unwrap()
    }

    async fn call_op(driver: &OpenLarkDriver, name: &str, arguments: Value) -> Result<Value, ChannelError> {
        let res = driver
            .profile_call(ProfileCallReq {
                profile: "workspace_ops.v1".into(),
                method: "ops.call".into(),
                arguments: raw_json(json!({ "name": name, "arguments": arguments })),
            })
            .await?;
        Ok(serde_json::to_value(&res.result).unwrap())
    }

    async fn call_op_direct(driver: &OpenLarkDriver, method: &str, arguments: Value) -> Result<Value, ChannelError> {
        let res = driver
            .profile_call(ProfileCallReq {
                profile: "workspace_ops.v1".into(),
                method: method.into(),
                arguments: raw_json(arguments),
            })
            .await?;
        Ok(serde_json::to_value(&res.result).unwrap())
    }

    let dir = tempfile::tempdir().unwrap();
    let mut state = strict_state_with_prod_shapes();
    let dm2_oc = "oc_99999999999999999999999999999999";
    let cold_extra_int = "7367890123456789012";
    let cold_extra_oc = "oc_22222222222222222222222222222222";
    state.chats.insert(
        cold_extra_int.to_string(),
        json!({
            "id": cold_extra_int,
            "oc": cold_extra_oc,
            "kind": "group",
            "name": "Cold Extra",
            "external": false,
            "member_count": 2,
            "bot_count": 0,
        }),
    );
    for (idx, chat_int) in [GRP_INT, TOP_INT, DM1_INT].into_iter().enumerate() {
        let msg_id = format!("740000000000000000{idx}");
        state.messages.insert(
            msg_id.clone(),
            json!({
                "id": msg_id,
                "chat": chat_int,
                "sender": { "id": PEER, "name": "Bob", "kind": "user" },
                "content": { "text": "ping roadmap" },
                "created_ms": 1_700_000_000_000_i64 + idx as i64,
            }),
        );
    }

    let gw = MockGateway::start(state).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);
    let _ = driver.hello().await.unwrap();

    async fn resolve_count(gw: &MockGateway) -> usize {
        gw.state.lock().await.rpc_calls.iter().filter(|(m, _)| m == "chats.resolve").count()
    }

    // 1. Group `oc_` cold path via `search_messages`: resolves via `chats.resolve` (once), sends decimal ID.
    let sm_grp = call_op(&driver, "search_messages", json!({ "query": "ping", "chat": GRP_OC }))
        .await
        .expect("search_messages group oc_");
    assert_eq!(sm_grp["items"].as_array().unwrap().len(), 1);
    assert_eq!(resolve_count(&gw).await, 1);
    {
        let calls = &gw.state.lock().await.rpc_calls;
        let last_sm = calls.iter().rfind(|(m, _)| m == "search.messages").unwrap();
        assert_eq!(last_sm.1["chat"], GRP_INT);
    }

    // 2. Group `oc_` warm cache hits for `people_get` and `search_docs`: ZERO additional `chats.resolve`.
    let pg_grp = call_op(&driver, "people_get", json!({ "reference": format!("person:{PEER}"), "chat": GRP_OC }))
        .await
        .expect("people_get warm group oc_");
    assert_eq!(pg_grp["person"]["id"], PEER);
    assert_eq!(resolve_count(&gw).await, 1);
    {
        let calls = &gw.state.lock().await.rpc_calls;
        let last_pg = calls.iter().rfind(|(m, _)| m == "people.get").unwrap();
        assert_eq!(last_pg.1["chat"], GRP_INT);
    }

    call_op(&driver, "search_docs", json!({ "query": "plan", "chats": [GRP_OC] }))
        .await
        .expect("search_docs warm group oc_");
    assert_eq!(resolve_count(&gw).await, 1);
    {
        let calls = &gw.state.lock().await.rpc_calls;
        let last_sd = calls.iter().rfind(|(m, _)| m == "search.docs").unwrap();
        assert_eq!(last_sd.1["chats"], json!([GRP_INT]));
    }

    // 3. Topic `oc_` (`kind: "topic"`) cold via `people_get` -> 1 `chats.resolve`, warm via `search_messages` -> 0 more.
    call_op(&driver, "people_get", json!({ "reference": format!("person:{PEER}"), "chat": TOP_OC }))
        .await
        .expect("people_get cold topic oc_");
    assert_eq!(resolve_count(&gw).await, 2);
    {
        let calls = &gw.state.lock().await.rpc_calls;
        let last_pg = calls.iter().rfind(|(m, _)| m == "people.get").unwrap();
        assert_eq!(last_pg.1["chat"], TOP_INT);
    }

    let sm_top = call_op_direct(&driver, "search_messages", json!({ "query": "ping", "chat": TOP_OC }))
        .await
        .expect("search_messages warm topic oc_");
    assert_eq!(sm_top["items"].as_array().unwrap().len(), 1);
    assert_eq!(resolve_count(&gw).await, 2);
    {
        let calls = &gw.state.lock().await.rpc_calls;
        let last_sm = calls.iter().rfind(|(m, _)| m == "search.messages").unwrap();
        assert_eq!(last_sm.1["chat"], TOP_INT);
    }

    // 4. DM numeric ID (`kind: "p2p"`) passes through unchanged across all 3 tools with 0 `chats.resolve`.
    let sm_dm = call_op(&driver, "search_messages", json!({ "query": "ping", "chat": DM1_INT }))
        .await
        .expect("search_messages DM numeric");
    assert_eq!(sm_dm["items"].as_array().unwrap().len(), 1);
    call_op(&driver, "search_docs", json!({ "query": "plan", "chats": [DM1_INT] }))
        .await
        .expect("search_docs DM numeric");
    call_op(&driver, "people_get", json!({ "reference": format!("person:{PEER}"), "chat": DM1_INT }))
        .await
        .expect("people_get DM numeric");
    assert_eq!(resolve_count(&gw).await, 2);
    {
        let calls = &gw.state.lock().await.rpc_calls;
        assert_eq!(calls.iter().rfind(|(m, _)| m == "search.messages").unwrap().1["chat"], DM1_INT);
        assert_eq!(calls.iter().rfind(|(m, _)| m == "search.docs").unwrap().1["chats"], json!([DM1_INT]));
        assert_eq!(calls.iter().rfind(|(m, _)| m == "people.get").unwrap().1["chat"], DM1_INT);
    }

    // 5. `search_docs` mixed `[group_oc, dm_numeric, topic_oc]`, Wiki `spaces` untouched, and empty `chats: []`.
    call_op(
        &driver,
        "search_docs",
        json!({
            "query": "roadmap",
            "chats": [GRP_OC, DM1_INT, TOP_OC],
            "spaces": ["7001112223334445556", "wikspc_token_1"],
        }),
    )
    .await
    .expect("search_docs mixed array");
    {
        let calls = &gw.state.lock().await.rpc_calls;
        let last_sd = calls.iter().rfind(|(m, _)| m == "search.docs").unwrap();
        assert_eq!(last_sd.1["chats"], json!([GRP_INT, DM1_INT, TOP_INT]));
        assert_eq!(last_sd.1["spaces"], json!(["7001112223334445556", "wikspc_token_1"]));
    }

    call_op(&driver, "search_docs", json!({ "query": "empty", "chats": [] })).await.expect("search_docs empty chats");
    {
        let calls = &gw.state.lock().await.rpc_calls;
        assert_eq!(calls.iter().rfind(|(m, _)| m == "search.docs").unwrap().1["chats"], json!([]));
    }
    assert_eq!(resolve_count(&gw).await, 2);

    // 6. Malformed/empty chat IDs fail locally (0 gateway calls); unknown & DM `oc_` fail with SpaceNotFound.
    let rpc_before_invalid = gw.state.lock().await.rpc_calls.len();
    for bad in ["oc_bad-id", ""] {
        let e1 = call_op(&driver, "search_messages", json!({ "query": "x", "chat": bad })).await.unwrap_err();
        assert_eq!(e1.code, ChannelErrorCode::InvalidRequest, "search_messages {bad:?}");
        let e2 = call_op(&driver, "search_docs", json!({ "query": "x", "chats": [bad] })).await.unwrap_err();
        assert_eq!(e2.code, ChannelErrorCode::InvalidRequest, "search_docs {bad:?}");
        let e3 = call_op(&driver, "people_get", json!({ "reference": format!("person:{PEER}"), "chat": bad }))
            .await
            .unwrap_err();
        assert_eq!(e3.code, ChannelErrorCode::InvalidRequest, "people_get {bad:?}");
    }
    assert_eq!(gw.state.lock().await.rpc_calls.len(), rpc_before_invalid);

    let unknown_err =
        call_op(&driver, "search_messages", json!({ "query": "x", "chat": "oc_ffffffffffffffffffffffffffffffff" }))
            .await
            .unwrap_err();
    assert_eq!(unknown_err.code, ChannelErrorCode::SpaceNotFound);

    let dm_oc_err = call_op(&driver, "people_get", json!({ "reference": format!("person:{PEER}"), "chat": dm2_oc }))
        .await
        .unwrap_err();
    assert_eq!(dm_oc_err.code, ChannelErrorCode::SpaceNotFound);

    // 7. Without `chats.read` scope: warm cached `GRP_OC` still works; cold `oc_` fails MissingPermission.
    let _ = stop_tx.send(true);
    let sub_before_restart = gw.current_subscribe_gen();
    {
        let mut st = gw.state.lock().await;
        st.scopes.retain(|s| s != "chats.read");
        st.rpc_calls.clear();
    }
    let (stop2_tx, stop2_rx) = watch::channel(false);
    let driver2 = OpenLarkDriver::start(gw.settings(dir.path()), stop2_rx);
    gw.wait_for_subscribe_gen(sub_before_restart).await;
    let _ = driver2.hello().await.unwrap();

    call_op(&driver2, "search_messages", json!({ "query": "ping", "chat": GRP_OC }))
        .await
        .expect("warm cached GRP_OC works even without chats.read");
    assert_eq!(resolve_count(&gw).await, 0);

    let missing_scope_err =
        call_op(&driver2, "search_docs", json!({ "query": "plan", "chats": [cold_extra_oc] })).await.unwrap_err();
    assert_eq!(
        missing_scope_err,
        ChannelError::missing_permission("chats.read"),
        "cold oc_ without chats.read must fail with missing_permission"
    );
    assert_eq!(resolve_count(&gw).await, 0);

    let _ = stop2_tx.send(true);
}
