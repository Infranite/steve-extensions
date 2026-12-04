//! Regression tests proving the openlark realtime inbound feeder never suffers
//! head-of-line blocking behind hanging or unresolvable space / sender-name lookups,
//! and never leaks unresolved numeric group IDs to Hub on `chats.get` timeout.

mod common;

use std::collections::HashMap;
use std::io::Write;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use serde_json::json;
use steve_channel_api::{
    AckBatchReq, ChannelDriver, GapScope, GetMessagesReq, InboundEnvelope, InboundEvent, MessageCreatedEvent,
    MessageLocator, NameResolutionSource, RemoteSpaceId, SpaceChangeKind, SubscribeFrom, SubscribeReq, TimestampMs,
};
use steve_plugin_openlark::chat_map::CHAT_MAP_FILE;
use steve_plugin_openlark::driver::OpenLarkDriver;
use steve_plugin_openlark::store;
use tokio::sync::watch;

use common::{GatewayFault, GatewayState, MockGateway, PEER, SPACE_ID, SPACE_OC_ID};

const GRP_INT: &str = "7312345678901234567";
const GRP_OC: &str = "oc_a1b2c3d4e5f60718293a4b5c6d7e8f90";
const DM_INT: &str = "7312345678901234568";

fn push_msg(state: &mut GatewayState, chat: &str, id: &str, sender_id: &str, sender_name: Option<&str>) {
    let ts = TimestampMs::now_utc().as_i64();
    let sender = match sender_name {
        Some(name) => json!({ "id": sender_id, "name": name, "kind": "user" }),
        None => json!({ "id": sender_id, "kind": "user" }),
    };
    state.broadcast_change(json!({
        "kind": "message",
        "op": "upsert",
        "chat": chat,
        "mine": false,
        "at_ms": ts,
        "message": {
            "id": id,
            "chat": chat,
            "sender": sender,
            "created_ms": ts,
            "content": { "type": "text", "text": format!("body {id}") }
        }
    }));
}

async fn recv_n_envelopes(
    driver: &OpenLarkDriver,
    rx: &mut tokio::sync::mpsc::Receiver<steve_channel_api::InboundBatch>,
    count: usize,
    timeout: Duration,
    mut pred: impl FnMut(&InboundEvent) -> bool,
) -> Vec<(Instant, InboundEnvelope)> {
    let deadline = tokio::time::Instant::now() + timeout;
    let mut out = Vec::with_capacity(count);
    while out.len() < count {
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        let batch = tokio::time::timeout(rem, rx.recv())
            .await
            .unwrap_or_else(|_| panic!("timed out after {timeout:?} waiting for {} events (got {})", count, out.len()))
            .expect("subscription channel closed");
        let ack_req = AckBatchReq { subscription: batch.subscription, seq: batch.seq };
        let arrived = Instant::now();
        for env in batch.events {
            if pred(&env.payload) {
                out.push((arrived, env));
            }
        }
        let _ = driver.ack(ack_req).await;
    }
    out
}

async fn recv_n_messages(
    driver: &OpenLarkDriver,
    rx: &mut tokio::sync::mpsc::Receiver<steve_channel_api::InboundBatch>,
    count: usize,
    timeout: Duration,
) -> Vec<(Instant, MessageCreatedEvent)> {
    recv_n_envelopes(driver, rx, count, timeout, |ev| matches!(ev, InboundEvent::MessageCreated(_)))
        .await
        .into_iter()
        .filter_map(|(at, env)| match env.payload {
            InboundEvent::MessageCreated(m) => Some((at, m)),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn hanging_people_batch_is_bounded_and_preserves_order() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = GatewayState::full();
    state.rpc_delays.insert("people.batch".to_string(), Duration::from_secs(2));

    let gw = MockGateway::start(state).await;
    let mut settings = gw.settings(dir.path());
    settings.timing.realtime_enrich_budget = Duration::from_millis(120);
    settings.timing.sender_miss_ttl = Duration::from_secs(60);

    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(settings, stop_rx);
    let _ = driver.hello().await.unwrap();
    gw.wait_for_subscribe_gen(0).await;
    let (_sub, mut rx) = driver.subscribe(SubscribeReq { from: SubscribeFrom::Now }).await.unwrap();

    // Pre-warm space mapping so only sender resolution is exercised below.
    {
        let mut st = gw.state.lock().await;
        push_msg(&mut st, SPACE_ID, "m_warm", PEER, Some("Bob"));
    }
    let warm = recv_n_messages(&driver, &mut rx, 1, Duration::from_secs(2)).await;
    assert_eq!(warm[0].1.locator.space_id.as_str(), SPACE_OC_ID);

    let started = Instant::now();
    {
        let mut st = gw.state.lock().await;
        push_msg(&mut st, SPACE_ID, "m1", "u_slow_bot", None);
        push_msg(&mut st, SPACE_ID, "m2", "u_slow_bot", None);
        push_msg(&mut st, SPACE_ID, "m3", "u_alice", Some("Alice"));
    }

    let got = recv_n_messages(&driver, &mut rx, 3, Duration::from_secs(1)).await;
    let total_elapsed = started.elapsed();

    let ids: Vec<&str> = got.iter().map(|(_, m)| m.locator.source_id.as_ref().unwrap().as_str()).collect();
    assert_eq!(ids, vec!["m1", "m2", "m3"], "per-chat FIFO order must be preserved");
    assert!(total_elapsed < Duration::from_millis(800), "feeder took {total_elapsed:?}, expected < 800ms");

    // Repeated message from the in-flight sender flows immediately behind m1.
    assert_eq!(got[0].1.sender.display_name, None);
    assert_eq!(got[0].1.sender.name_source, Some(NameResolutionSource::Unresolved));
    assert_eq!(got[1].1.sender.display_name, None);
    assert_eq!(got[1].1.sender.name_source, Some(NameResolutionSource::Unresolved));
    assert_eq!(got[2].1.sender.display_name.as_deref(), Some("Alice"));
    assert_eq!(got[2].1.sender.name_source, Some(NameResolutionSource::MessageInline));
    assert!(
        got[1].0.duration_since(got[0].0) < Duration::from_millis(120),
        "m2 waited behind m1 instead of skipping in-flight lookup"
    );

    // At most 1 timed-out realtime call + 1 single-flight background warmup call.
    let started_calls = &gw.state.lock().await.rpc_started;
    let people_calls = started_calls.iter().filter(|(m, _)| m == "people.batch").count();
    let member_calls = started_calls.iter().filter(|(m, _)| m == "chats.members").count();
    let history_calls = started_calls.iter().filter(|(m, _)| m == "messages.history").count();
    assert!(people_calls <= 2, "expected <= 2 single-flight people.batch calls, got {people_calls}");
    assert!(member_calls <= 1, "expected <= 1 background member scan, got {member_calls}");
    assert!(history_calls <= 1, "expected <= 1 background history scan, got {history_calls}");

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn background_sender_lookup_miss_populates_negative_cache() {
    let dir = tempfile::tempdir().unwrap();
    let state = GatewayState::full();

    let gw = MockGateway::start(state).await;
    let mut settings = gw.settings(dir.path());
    settings.timing.sender_miss_ttl = Duration::from_secs(60);

    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(settings, stop_rx);
    let _ = driver.hello().await.unwrap();
    gw.wait_for_subscribe_gen(0).await;
    let (_sub, mut rx) = driver.subscribe(SubscribeReq { from: SubscribeFrom::Now }).await.unwrap();

    // Warm space mapping first.
    {
        let mut st = gw.state.lock().await;
        push_msg(&mut st, SPACE_ID, "m_warm", PEER, Some("Bob"));
    }
    let _ = recv_n_messages(&driver, &mut rx, 1, Duration::from_secs(2)).await;

    // Unknown sender not present in directory, member list, or mention window.
    {
        let mut st = gw.state.lock().await;
        push_msg(&mut st, SPACE_ID, "m1", "u_nobody", None);
    }
    let first = recv_n_messages(&driver, &mut rx, 1, Duration::from_secs(2)).await;
    assert_eq!(first[0].1.sender.name_source, Some(NameResolutionSource::Unresolved));

    // Wait briefly for background member/history miss to complete and populate negative cache.
    tokio::time::sleep(Duration::from_millis(80)).await;
    let calls_before = gw.state.lock().await.rpc_started.len();

    {
        let mut st = gw.state.lock().await;
        push_msg(&mut st, SPACE_ID, "m2", "u_nobody", None);
    }
    let second = recv_n_messages(&driver, &mut rx, 1, Duration::from_secs(1)).await;
    assert_eq!(second[0].1.sender.name_source, Some(NameResolutionSource::Unresolved));

    tokio::time::sleep(Duration::from_millis(50)).await;
    let new_calls = gw.state.lock().await.rpc_started[calls_before..].to_vec();
    assert!(new_calls.is_empty(), "negatively cached sender must not trigger any repeat lookups, got {new_calls:?}");

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn hanging_member_and_history_scans_never_block_realtime_or_repeat() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = GatewayState::full();
    state.features.retain(|f| f != "org.v1");
    state.scopes.retain(|s| s != "people.read" && s != "org.read");
    state.rpc_delays.insert("chats.members".to_string(), Duration::from_secs(2));
    state.rpc_delays.insert("messages.history".to_string(), Duration::from_secs(2));

    let gw = MockGateway::start(state).await;
    let mut settings = gw.settings(dir.path());
    settings.timing.realtime_enrich_budget = Duration::from_millis(120);
    settings.timing.sender_miss_ttl = Duration::from_secs(60);

    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(settings, stop_rx);
    let _ = driver.hello().await.unwrap();
    gw.wait_for_subscribe_gen(0).await;
    let (_sub, mut rx) = driver.subscribe(SubscribeReq { from: SubscribeFrom::Now }).await.unwrap();

    // Warm space mapping before pushing unnamed bot messages.
    {
        let mut st = gw.state.lock().await;
        push_msg(&mut st, SPACE_ID, "m_warm", PEER, Some("Bob"));
    }
    let _ = recv_n_messages(&driver, &mut rx, 1, Duration::from_secs(2)).await;

    let started = Instant::now();
    {
        let mut st = gw.state.lock().await;
        push_msg(&mut st, SPACE_ID, "m1", "u_ghost_bot", None);
        push_msg(&mut st, SPACE_ID, "m2", "u_ghost_bot", None);
        push_msg(&mut st, SPACE_ID, "m3", "u_ghost_bot", None);
        push_msg(&mut st, SPACE_ID, "m4", PEER, Some("Bob"));
    }

    let got = recv_n_messages(&driver, &mut rx, 4, Duration::from_millis(800)).await;
    let elapsed = started.elapsed();

    let ids: Vec<&str> = got.iter().map(|(_, m)| m.locator.source_id.as_ref().unwrap().as_str()).collect();
    assert_eq!(ids, vec!["m1", "m2", "m3", "m4"]);
    assert!(elapsed < Duration::from_millis(400), "realtime feeder waited {elapsed:?} for background scans");

    // Yield briefly so the spawned task has sent its first `chats.members` request, then verify dedup.
    tokio::time::sleep(Duration::from_millis(50)).await;
    let member_calls = gw.state.lock().await.rpc_started.iter().filter(|(m, _)| m == "chats.members").count();
    assert!(member_calls <= 1, "expected at most 1 background chats.members scan, got {member_calls}");

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn slow_chats_get_stages_per_chat_without_leaking_numeric_id_and_never_blocks_other_chats() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = GatewayState::full();
    state.chats.insert(
        GRP_INT.to_string(),
        json!({
            "id": GRP_INT,
            "oc": GRP_OC,
            "kind": "group",
            "name": "Alert Room",
            "external": false,
            "member_count": 2,
            "bot_count": 1,
        }),
    );

    let gw = MockGateway::start(state).await;
    let mut settings = gw.settings(dir.path());
    settings.timing.realtime_enrich_budget = Duration::from_millis(120);

    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(settings, stop_rx);
    let _ = driver.hello().await.unwrap();
    gw.wait_for_subscribe_gen(0).await;
    let (_sub, mut rx) = driver.subscribe(SubscribeReq { from: SubscribeFrom::Now }).await.unwrap();

    // Warm `SPACE_ID -> SPACE_OC_ID` first, then inject a slow `chats.get` delay for cold chats.
    {
        let mut st = gw.state.lock().await;
        push_msg(&mut st, SPACE_ID, "m_warm", PEER, Some("Bob"));
    }
    let _ = recv_n_messages(&driver, &mut rx, 1, Duration::from_secs(2)).await;
    gw.state.lock().await.chats_get_delay = Some(Duration::from_millis(450));

    let started = Instant::now();
    {
        let mut st = gw.state.lock().await;
        push_msg(&mut st, GRP_INT, "m1", PEER, Some("Bob"));
        push_msg(&mut st, GRP_INT, "m2", PEER, Some("Bob"));
        push_msg(&mut st, SPACE_ID, "b1", PEER, Some("Bob"));
    }

    // Other warm chat (`b1`) MUST arrive first without blocking on `GRP_INT`'s 450 ms `chats.get`!
    let first = recv_n_envelopes(&driver, &mut rx, 1, Duration::from_millis(400), |ev| {
        matches!(ev, InboundEvent::MessageCreated(_))
    })
    .await;
    let b1_elapsed = started.elapsed();
    let b1_utc_ms = TimestampMs::now_utc().as_i64();
    let b1_msg = match &first[0].1.payload {
        InboundEvent::MessageCreated(m) => m,
        _ => unreachable!(),
    };
    assert_eq!(b1_msg.locator.source_id.as_ref().unwrap().as_str(), "b1");
    assert_eq!(b1_msg.locator.space_id.as_str(), SPACE_OC_ID);
    assert!(b1_elapsed < Duration::from_millis(350), "warm chat b1 blocked for {b1_elapsed:?} behind slow GRP_INT");
    assert!(
        store::read_json::<HashMap<String, String>>(&dir.path().join(CHAT_MAP_FILE))
            .is_none_or(|m| !m.contains_key(GRP_INT)),
        "pending cold group must never pin internal id in chats.json"
    );

    // Wait for `m1` and `m2` to flush in exact FIFO order with resolved `GRP_OC` (NEVER `GRP_INT`!).
    let flushed = recv_n_envelopes(&driver, &mut rx, 2, Duration::from_secs(2), |ev| {
        matches!(ev, InboundEvent::MessageCreated(_))
    })
    .await;
    let flush_ids: Vec<&str> = flushed
        .iter()
        .map(|(_, env)| match &env.payload {
            InboundEvent::MessageCreated(m) => m.locator.source_id.as_ref().unwrap().as_str(),
            _ => unreachable!(),
        })
        .collect();
    assert_eq!(flush_ids, vec!["m1", "m2"]);
    for (_, env) in &flushed {
        let InboundEvent::MessageCreated(m) = &env.payload else { unreachable!() };
        assert_eq!(m.locator.space_id.as_str(), GRP_OC, "staged event must never emit numeric internal id");
        // H-N2: `received_at` was captured at feeder entry (before flush delivery after 450ms delay).
        assert!(
            env.received_at.as_i64() <= b1_utc_ms + 50,
            "received_at {} should reflect feeder entry <= {b1_utc_ms}",
            env.received_at.as_i64()
        );
    }

    // Subsequent message resolves canonical `oc_` immediately without another `chats.get`.
    {
        let mut st = gw.state.lock().await;
        push_msg(&mut st, GRP_INT, "m3", PEER, Some("Bob"));
    }
    let third = recv_n_messages(&driver, &mut rx, 1, Duration::from_secs(1)).await;
    assert_eq!(third[0].1.locator.space_id.as_str(), GRP_OC);

    let grp_calls =
        gw.state.lock().await.rpc_started.iter().filter(|(m, p)| m == "chats.get" && p["chat"] == GRP_INT).count();
    assert_eq!(grp_calls, 1, "background single-flight must issue only one chats.get for GRP_INT");

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn slow_chats_get_for_dm_stages_then_flushes_with_canonical_numeric_id() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = GatewayState::full();
    state.chats.insert(
        DM_INT.to_string(),
        json!({
            "id": DM_INT,
            "kind": "p2p",
            "name": "Bob DM",
            "external": false,
            "member_count": 2,
            "bot_count": 0,
        }),
    );

    let gw = MockGateway::start(state).await;
    let mut settings = gw.settings(dir.path());
    settings.timing.realtime_enrich_budget = Duration::from_millis(100);

    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(settings, stop_rx);
    let _ = driver.hello().await.unwrap();
    gw.wait_for_subscribe_gen(0).await;
    let (_sub, mut rx) = driver.subscribe(SubscribeReq { from: SubscribeFrom::Now }).await.unwrap();

    // Warm `SPACE_ID`, then enable slow `chats.get`.
    {
        let mut st = gw.state.lock().await;
        push_msg(&mut st, SPACE_ID, "m_warm", PEER, Some("Bob"));
    }
    let _ = recv_n_messages(&driver, &mut rx, 1, Duration::from_secs(2)).await;
    gw.state.lock().await.chats_get_delay = Some(Duration::from_millis(350));

    let started = Instant::now();
    {
        let mut st = gw.state.lock().await;
        push_msg(&mut st, DM_INT, "dm1", PEER, Some("Bob"));
        push_msg(&mut st, SPACE_ID, "warm2", PEER, Some("Bob"));
    }

    let got = recv_n_messages(&driver, &mut rx, 2, Duration::from_secs(2)).await;
    assert_eq!(got[0].1.locator.source_id.as_ref().unwrap().as_str(), "warm2");
    assert!(got[0].0.duration_since(started) < Duration::from_millis(300), "warm2 blocked behind slow p2p chats.get");
    assert_eq!(got[1].1.locator.source_id.as_ref().unwrap().as_str(), "dm1");
    assert_eq!(got[1].1.locator.space_id.as_str(), DM_INT);
    assert!(
        store::read_json::<HashMap<String, String>>(&dir.path().join(CHAT_MAP_FILE))
            .is_none_or(|m| !m.contains_key(DM_INT)),
        "p2p DM mapping must stay in memory and never persist to chats.json"
    );

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn on_demand_rpc_resolve_external_space_id_keeps_full_call_timeout() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = GatewayState::full();
    state.chats.insert(
        GRP_INT.to_string(),
        json!({
            "id": GRP_INT,
            "oc": GRP_OC,
            "kind": "group",
            "name": "Cold RPC Room",
            "external": false,
        }),
    );
    state.messages.insert(
        "m_hist_cold".to_string(),
        json!({
            "id": "m_hist_cold",
            "chat": GRP_INT,
            "sender": { "id": PEER, "name": "Bob", "kind": "user" },
            "created_ms": TimestampMs::now_utc().as_i64() - 5_000,
            "content": { "type": "text", "text": "historical item" },
        }),
    );
    // `chats.get` delay (250 ms) > realtime budget (80 ms), but well within `call_timeout` (5 s).
    state.chats_get_delay = Some(Duration::from_millis(250));

    let gw = MockGateway::start(state).await;
    let mut settings = gw.settings(dir.path());
    settings.timing.realtime_enrich_budget = Duration::from_millis(80);

    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(settings, stop_rx);
    let _ = driver.hello().await.unwrap();

    let got = driver
        .get_messages(GetMessagesReq { locators: vec![MessageLocator::from_source(GRP_INT, "m_hist_cold")] })
        .await
        .unwrap();
    let ev = got[0].as_ref().expect("message should resolve");
    assert_eq!(ev.locator.space_id.as_str(), GRP_OC);

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn gap_event_with_many_cold_chats_does_not_stall_feeder_and_avoids_numeric_ids() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = GatewayState::full();
    let cold_chats: Vec<String> = (0..10).map(|i| format!("73999000000000000{i:02}")).collect();
    state.chats_get_delay = Some(Duration::from_millis(600));

    let gw = MockGateway::start(state).await;
    let mut settings = gw.settings(dir.path());
    settings.timing.realtime_enrich_budget = Duration::from_millis(120);

    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(settings, stop_rx);
    let _ = driver.hello().await.unwrap();
    gw.wait_for_subscribe_gen(0).await;
    let (_sub, mut rx) = driver.subscribe(SubscribeReq { from: SubscribeFrom::Now }).await.unwrap();

    let started = Instant::now();
    {
        let mut st = gw.state.lock().await;
        st.broadcast_change(json!({
            "kind": "gap",
            "from": 0,
            "to": 0,
            "chats": cold_chats,
            "at_ms": TimestampMs::now_utc().as_i64(),
        }));
    }
    let gap_evs = recv_n_envelopes(&driver, &mut rx, 1, Duration::from_millis(400), |ev| {
        matches!(ev, InboundEvent::StreamGap(_))
    })
    .await;
    let elapsed = started.elapsed();
    assert!(elapsed < Duration::from_millis(300), "gap with 10 cold chats stalled feeder for {elapsed:?}");
    let InboundEvent::StreamGap(gap) = &gap_evs[0].1.payload else { unreachable!() };
    assert_eq!(gap.affected_spaces, GapScope::All);

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn residual_budget_people_batch_timeout_hands_off_to_background_instead_of_negative_caching() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = GatewayState::full();
    state.chats.insert(
        GRP_INT.to_string(),
        json!({
            "id": GRP_INT,
            "oc": GRP_OC,
            "kind": "group",
            "name": "Residual Group",
            "external": false,
        }),
    );
    state.org_people.insert(
        "u_late_dir".to_string(),
        json!({
            "id": "u_late_dir",
            "name": "Late Dir User",
            "kind": "user",
        }),
    );
    // `chats.get` consumes ~180 ms of the 250 ms budget, leaving ~70 ms for `people.batch` (180 ms).
    state.chats_get_delay = Some(Duration::from_millis(180));
    state.rpc_delays.insert("people.batch".to_string(), Duration::from_millis(180));

    let gw = MockGateway::start(state).await;
    let mut settings = gw.settings(dir.path());
    settings.timing.realtime_enrich_budget = Duration::from_millis(250);
    settings.timing.sender_miss_ttl = Duration::from_secs(60);

    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(settings, stop_rx);
    let _ = driver.hello().await.unwrap();
    gw.wait_for_subscribe_gen(0).await;
    let (_sub, mut rx) = driver.subscribe(SubscribeReq { from: SubscribeFrom::Now }).await.unwrap();

    let started = Instant::now();
    {
        let mut st = gw.state.lock().await;
        push_msg(&mut st, GRP_INT, "m_res_1", "u_late_dir", None);
    }

    let got1 = recv_n_envelopes(&driver, &mut rx, 1, Duration::from_secs(1), |ev| {
        matches!(ev, InboundEvent::MessageCreated(_))
    })
    .await;
    let elapsed = started.elapsed();
    let InboundEvent::MessageCreated(ref m1) = got1[0].1.payload else { unreachable!() };
    assert_eq!(m1.locator.space_id.as_str(), GRP_OC);
    assert_eq!(m1.sender.name_source, Some(NameResolutionSource::Unresolved));
    assert!(elapsed < Duration::from_millis(400), "feeder took {elapsed:?}, expected < 400ms");

    // Wait for background `people.batch` warmup (180 ms) to resolve and cache "Late Dir User".
    tokio::time::sleep(Duration::from_millis(300)).await;
    {
        let mut st = gw.state.lock().await;
        push_msg(&mut st, GRP_INT, "m_res_2", "u_late_dir", None);
    }
    let got2 = recv_n_messages(&driver, &mut rx, 1, Duration::from_secs(1)).await;
    assert_eq!(got2[0].1.sender.display_name.as_deref(), Some("Late Dir User"));
    assert_eq!(got2[0].1.sender.name_source, Some(NameResolutionSource::CachedRoster));

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn realtime_and_on_demand_chats_get_share_single_flight() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = GatewayState::full();
    state.chats.insert(
        GRP_INT.to_string(),
        json!({
            "id": GRP_INT,
            "oc": GRP_OC,
            "kind": "group",
            "name": "Shared Flight Group",
            "external": false,
        }),
    );
    state.chats_get_delay = Some(Duration::from_millis(350));

    let gw = MockGateway::start(state).await;
    let mut settings = gw.settings(dir.path());
    settings.timing.realtime_enrich_budget = Duration::from_millis(80);

    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(settings, stop_rx);
    let _ = driver.hello().await.unwrap();
    gw.wait_for_subscribe_gen(0).await;
    let (_sub, mut rx) = driver.subscribe(SubscribeReq { from: SubscribeFrom::Now }).await.unwrap();

    {
        let mut st = gw.state.lock().await;
        push_msg(&mut st, GRP_INT, "m_sf_1", PEER, Some("Bob"));
    }
    // Give feeder ~30ms to initiate background `chats.get`, then trigger concurrent on-demand `get_space`.
    tokio::time::sleep(Duration::from_millis(30)).await;
    let meta = driver.get_space(&RemoteSpaceId::from(GRP_INT)).await.unwrap();
    assert_eq!(meta.space_id.as_str(), GRP_OC);

    let flushed = recv_n_messages(&driver, &mut rx, 1, Duration::from_secs(1)).await;
    assert_eq!(flushed[0].1.locator.space_id.as_str(), GRP_OC);

    let calls =
        gw.state.lock().await.rpc_started.iter().filter(|(m, p)| m == "chats.get" && p["chat"] == GRP_INT).count();
    assert_eq!(calls, 1, "realtime feeder and get_space must share one inflight chats.get");

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn space_and_sender_lookups_share_single_realtime_budget() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = GatewayState::full();
    state.chats.insert(
        GRP_INT.to_string(),
        json!({
            "id": GRP_INT,
            "oc": GRP_OC,
            "kind": "group",
            "name": "Alert Room",
            "external": false,
        }),
    );
    // `chats.get` completes just inside the 250 ms budget (180 ms), leaving only ~70 ms for `people.batch` (800 ms).
    state.chats_get_delay = Some(Duration::from_millis(180));
    state.rpc_delays.insert("people.batch".to_string(), Duration::from_millis(800));

    let gw = MockGateway::start(state).await;
    let mut settings = gw.settings(dir.path());
    settings.timing.realtime_enrich_budget = Duration::from_millis(250);

    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(settings, stop_rx);
    let _ = driver.hello().await.unwrap();
    gw.wait_for_subscribe_gen(0).await;
    let (_sub, mut rx) = driver.subscribe(SubscribeReq { from: SubscribeFrom::Now }).await.unwrap();

    let started = Instant::now();
    {
        let mut st = gw.state.lock().await;
        push_msg(&mut st, GRP_INT, "m_shared", "u_slow_bot", None);
    }

    let got = recv_n_messages(&driver, &mut rx, 1, Duration::from_secs(1)).await;
    let elapsed = started.elapsed();

    assert_eq!(got[0].1.locator.space_id.as_str(), GRP_OC);
    assert_eq!(got[0].1.sender.name_source, Some(NameResolutionSource::Unresolved));
    assert!(
        elapsed < Duration::from_millis(380),
        "space + sender lookups exceeded shared 250 ms budget (took {elapsed:?})"
    );

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn normal_fast_senders_resolve_directory_then_cached_roster() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = GatewayState::full();
    state.org_people.insert(
        "u_fast_dir".to_string(),
        json!({
            "id": "u_fast_dir",
            "name": "Fast Dir User",
            "kind": "user",
        }),
    );

    let gw = MockGateway::start(state).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);
    let _ = driver.hello().await.unwrap();
    gw.wait_for_subscribe_gen(0).await;
    let (_sub, mut rx) = driver.subscribe(SubscribeReq { from: SubscribeFrom::Now }).await.unwrap();

    {
        let mut st = gw.state.lock().await;
        push_msg(&mut st, SPACE_ID, "m_d1", "u_fast_dir", None);
    }
    let first = recv_n_messages(&driver, &mut rx, 1, Duration::from_secs(2)).await;
    assert_eq!(first[0].1.sender.display_name.as_deref(), Some("Fast Dir User"));
    assert_eq!(first[0].1.sender.name_source, Some(NameResolutionSource::Directory));

    {
        let mut st = gw.state.lock().await;
        push_msg(&mut st, SPACE_ID, "m_d2", "u_fast_dir", None);
    }
    let second = recv_n_messages(&driver, &mut rx, 1, Duration::from_secs(2)).await;
    assert_eq!(second[0].1.sender.display_name.as_deref(), Some("Fast Dir User"));
    assert_eq!(second[0].1.sender.name_source, Some(NameResolutionSource::CachedRoster));

    let people_calls = gw.state.lock().await.rpc_calls.iter().filter(|(m, _)| m == "people.batch").count();
    assert_eq!(people_calls, 1, "second unnamed message must hit CachedRoster without another people.batch");

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn directory_sender_lookup_backfills_missing_avatar_and_asset_id() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = GatewayState::full();
    state.org_people.insert(
        "u_avatar_dir".to_string(),
        json!({
            "id": "u_avatar_dir",
            "name": "Dir Avatar",
            "kind": "user",
            "avatar_url": "https://s16-imfile-sg.feishucdn.com/static-resource/v1/v3_synthetic_dir~",
            "avatar_ref": "a.u.u_avatar_dir.dGVzdA"
        }),
    );

    let gw = MockGateway::start(state).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);
    let _ = driver.hello().await.unwrap();
    gw.wait_for_subscribe_gen(0).await;
    let (_sub, mut rx) = driver.subscribe(SubscribeReq { from: SubscribeFrom::Now }).await.unwrap();

    {
        let mut st = gw.state.lock().await;
        push_msg(&mut st, SPACE_ID, "m_av_1", "u_avatar_dir", None);
    }
    let delivered = recv_n_messages(&driver, &mut rx, 1, Duration::from_secs(2)).await;
    assert_eq!(delivered[0].1.sender.display_name.as_deref(), Some("Dir Avatar"));
    assert_eq!(delivered[0].1.sender.name_source, Some(NameResolutionSource::Directory));
    assert_eq!(
        delivered[0].1.sender.avatar_url.as_deref(),
        Some("https://s16-imfile-sg.feishucdn.com/static-resource/v1/v3_synthetic_dir~")
    );
    assert_eq!(delivered[0].1.sender.avatar_asset_id.as_ref().map(|a| a.as_str()), Some("a.u.u_avatar_dir.dGVzdA"));

    let people_calls = gw.state.lock().await.rpc_calls.iter().filter(|(m, _)| m == "people.batch").count();
    assert_eq!(people_calls, 1);

    let _ = stop_tx.send(true);
}

#[derive(Clone)]
struct SharedLogWriter(Arc<Mutex<Vec<u8>>>);

impl Write for SharedLogWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for SharedLogWriter {
    type Writer = Self;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

fn captured_log_buffer() -> &'static Arc<Mutex<Vec<u8>>> {
    static LOG_BUF: OnceLock<Arc<Mutex<Vec<u8>>>> = OnceLock::new();
    LOG_BUF.get_or_init(|| {
        let buf = Arc::new(Mutex::new(Vec::new()));
        let _ = tracing_subscriber::fmt()
            .with_writer(SharedLogWriter(Arc::clone(&buf)))
            .with_max_level(tracing::Level::INFO)
            .with_ansi(false)
            .try_init();
        buf
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn logs_staging_info_and_warn_chat_ids_without_message_text_or_names() {
    let log_buf = captured_log_buffer();
    let log_offset = log_buf.lock().unwrap().len();

    let bg_chat = "7399900000000000001";
    let direct_chat = "7399900000000000002";
    let secret_body = "SECRET_MSG_BODY_NEVER_LOG";
    let secret_sender = "SecretSenderAlice";

    let dir = tempfile::tempdir().unwrap();
    let mut state = GatewayState::full();
    state.chats.insert(
        bg_chat.to_string(),
        json!({
            "id": bg_chat,
            "oc": "oc_9990000000000001",
            "kind": "group",
            "name": "SecretGroupTitle",
            "external": false,
        }),
    );
    state.chats_get_delay = Some(Duration::from_millis(160));
    state.chats_get_faults.push_back(GatewayFault { code: "upstream".into(), ..Default::default() });

    let gw = MockGateway::start(state).await;
    let mut settings = gw.settings(dir.path());
    settings.timing.realtime_enrich_budget = Duration::from_millis(40);

    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(settings, stop_rx);
    let _ = driver.hello().await.unwrap();
    gw.wait_for_subscribe_gen(0).await;
    let (_sub, _rx) = driver.subscribe(SubscribeReq { from: SubscribeFrom::Now }).await.unwrap();

    // Message 1 exceeds realtime_enrich_budget and stages while background `chats.get` is in flight.
    {
        let mut st = gw.state.lock().await;
        let ts = TimestampMs::now_utc().as_i64();
        st.broadcast_change(json!({
            "kind": "message",
            "op": "upsert",
            "chat": bg_chat,
            "mine": false,
            "at_ms": ts,
            "message": {
                "id": "m_obs_1",
                "chat": bg_chat,
                "sender": { "id": "u_obs_1", "name": secret_sender, "kind": "user" },
                "created_ms": ts,
                "content": { "type": "text", "text": secret_body }
            }
        }));
    }
    tokio::time::sleep(Duration::from_millis(85)).await;

    // Second message in the same staged bucket must not emit the first-staged INFO log again.
    {
        let mut st = gw.state.lock().await;
        let ts = TimestampMs::now_utc().as_i64();
        st.broadcast_change(json!({
            "kind": "message",
            "op": "upsert",
            "chat": bg_chat,
            "mine": false,
            "at_ms": ts,
            "message": {
                "id": "m_obs_2",
                "chat": bg_chat,
                "sender": { "id": "u_obs_1", "name": secret_sender, "kind": "user" },
                "created_ms": ts,
                "content": { "type": "text", "text": secret_body }
            }
        }));
    }

    // Wait for background `chats.get` fault to be observed.
    tokio::time::sleep(Duration::from_millis(140)).await;

    // On-demand `chats.get` failure on a separate unresolved chat must log `chat_id` on WARN.
    {
        let mut st = gw.state.lock().await;
        st.chats_get_delay = None;
        st.chats_get_faults.push_back(GatewayFault { code: "upstream".into(), ..Default::default() });
    }
    let err = driver.get_space(&RemoteSpaceId::from(direct_chat)).await.unwrap_err();
    assert_ne!(format!("{err:?}"), "");

    tokio::time::sleep(Duration::from_millis(30)).await;
    let logs = String::from_utf8_lossy(&log_buf.lock().unwrap()[log_offset..]).into_owned();

    let first_stage_lines: Vec<&str> = logs
        .lines()
        .filter(|l| {
            l.contains("staged first inbound event for unresolved chat awaiting space id") && l.contains(bg_chat)
        })
        .collect();
    assert_eq!(first_stage_lines.len(), 1, "expected exactly one INFO first-stage log: {logs}");
    assert!(first_stage_lines[0].contains("INFO"), "expected INFO level: {logs}");

    assert!(
        logs.lines().any(|l| {
            l.contains("WARN")
                && l.contains("background chats.get failed; staging or retrying later")
                && l.contains(&format!("chat_id={bg_chat}"))
        }),
        "missing chat_id on background chats.get failed WARN: {logs}"
    );
    assert!(
        logs.lines().any(|l| {
            l.contains("WARN")
                && l.contains("chats.get failed; leaving chat mapping retryable")
                && l.contains(&format!("chat_id={direct_chat}"))
        }),
        "missing chat_id on chats.get failed WARN: {logs}"
    );
    assert!(!logs.contains(secret_body), "message text leaked into logs: {logs}");
    assert!(!logs.contains(secret_sender), "sender name leaked into logs: {logs}");
    assert!(!logs.contains("SecretGroupTitle"), "chat name leaked into logs: {logs}");

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn slow_bare_chat_upsert_and_cold_delete_do_not_block_other_chats_and_preserve_received_at() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = GatewayState::full();
    state.chats.insert(
        "7200901".to_string(),
        json!({
            "id": "7200901",
            "oc": "oc_warm_grp_901",
            "kind": "group",
            "name": "Warm Avatar Group",
            "external": false,
            "member_count": 3,
            "bot_count": 1,
        }),
    );
    state.chats.insert(
        "7200902".to_string(),
        json!({
            "id": "7200902",
            "oc": "oc_del_grp_902",
            "kind": "group",
            "name": "Cold Delete Group",
            "external": false,
            "member_count": 4,
            "bot_count": 1,
        }),
    );

    let gw = MockGateway::start(state).await;
    let mut settings = gw.settings(dir.path());
    settings.timing.realtime_enrich_budget = Duration::from_millis(80);
    settings.timing.call_timeout = Duration::from_secs(5);

    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(settings, stop_rx);
    let _ = driver.hello().await.unwrap();
    gw.wait_for_subscribe_gen(0).await;
    let (_sub, mut rx) = driver.subscribe(SubscribeReq { from: SubscribeFrom::Now }).await.unwrap();

    // Warm `SPACE_ID -> SPACE_OC_ID` and `7200901 -> oc_warm_grp_901` (`avatar = None`), leaving `7200902` cold.
    {
        let mut st = gw.state.lock().await;
        push_msg(&mut st, SPACE_ID, "warm_s", PEER, Some("Bob"));
        push_msg(&mut st, "7200901", "warm_901", PEER, Some("Bob"));
    }
    let _ = recv_n_messages(&driver, &mut rx, 2, Duration::from_secs(2)).await;

    {
        let mut st = gw.state.lock().await;
        st.chats_get_delay = Some(Duration::from_millis(550));
        st.chats.insert(
            "7200901".to_string(),
            json!({
                "id": "7200901",
                "oc": "oc_warm_grp_901",
                "kind": "group",
                "name": "Warm Avatar Group",
                "external": false,
                "member_count": 3,
                "bot_count": 1,
                "avatar_ref": "a.c.7200901.v_new",
            }),
        );
    }

    let started = Instant::now();
    let ts_ms = TimestampMs::now_utc().as_i64();
    {
        let mut st = gw.state.lock().await;
        st.broadcast_change(json!({
            "kind": "chat",
            "op": "upsert",
            "at_ms": ts_ms,
            "chat": "7200901",
        }));
        st.broadcast_change(json!({
            "kind": "chat",
            "op": "delete",
            "at_ms": ts_ms + 1,
            "chat": "7200902",
        }));
        push_msg(&mut st, SPACE_ID, "b1", PEER, Some("Bob"));
    }

    // Warm chat `b1` MUST arrive before the 550 ms background `chats.get` completes (and never block 5 s).
    let b1 = recv_n_messages(&driver, &mut rx, 1, Duration::from_millis(450)).await;
    let b1_elapsed = started.elapsed();
    let b1_utc_ms = TimestampMs::now_utc().as_i64();
    assert_eq!(b1[0].1.locator.source_id.as_ref().unwrap().as_str(), "b1");
    assert_eq!(b1[0].1.locator.space_id.as_str(), SPACE_OC_ID);
    assert!(
        b1_elapsed < Duration::from_millis(450),
        "warm chat b1 blocked for {b1_elapsed:?} behind slow chat upsert/delete"
    );

    let space_events =
        recv_n_envelopes(&driver, &mut rx, 2, Duration::from_secs(3), |ev| matches!(ev, InboundEvent::SpaceUpdated(_)))
            .await;
    let mut saw_avatar = false;
    let mut saw_left = false;
    for (_, env) in &space_events {
        // A3: staged SpaceUpdated events preserve batch-entry `received_at`.
        assert!(
            env.received_at.as_i64() <= b1_utc_ms + 50,
            "received_at {} should reflect feeder entry <= {b1_utc_ms}",
            env.received_at.as_i64()
        );
        let InboundEvent::SpaceUpdated(s) = &env.payload else { unreachable!() };
        match s.space_id.as_str() {
            "oc_warm_grp_901" => {
                assert_eq!(s.change, SpaceChangeKind::AvatarChanged);
                assert_eq!(
                    s.metadata.as_ref().and_then(|m| m.avatar_asset_id.as_ref()).map(|a| a.as_str()),
                    Some("a.c.7200901.v_new")
                );
                saw_avatar = true;
            }
            "oc_del_grp_902" => {
                assert_eq!(s.change, SpaceChangeKind::Left);
                assert!(s.metadata.is_none());
                saw_left = true;
            }
            other => panic!("unexpected SpaceUpdated space_id: {other}"),
        }
    }
    assert!(
        saw_avatar && saw_left,
        "expected both AvatarChanged and Left: saw_avatar={saw_avatar}, saw_left={saw_left}"
    );

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn non_dm_chat_changes_without_oc_never_emit_numeric_space_updated() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = GatewayState::full();
    state.chats.insert(
        "7200903".to_string(),
        json!({
            "id": "7200903",
            "kind": "group",
            "name": "Group Missing OC",
            "external": false,
            "member_count": 3,
            "bot_count": 1,
        }),
    );
    state.chats.insert(
        "7200905".to_string(),
        json!({
            "id": "7200905",
            "kind": "p2p",
            "name": "Direct Chat",
        }),
    );

    let gw = MockGateway::start(state).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);
    let _ = driver.hello().await.unwrap();
    gw.wait_for_subscribe_gen(0).await;
    let (_sub, mut rx) = driver.subscribe(SubscribeReq { from: SubscribeFrom::Now }).await.unwrap();

    // Warm `SPACE_ID -> SPACE_OC_ID`.
    {
        let mut st = gw.state.lock().await;
        push_msg(&mut st, SPACE_ID, "warm_s", PEER, Some("Bob"));
    }
    let _ = recv_n_messages(&driver, &mut rx, 1, Duration::from_secs(2)).await;

    let ts_ms = TimestampMs::now_utc().as_i64();
    {
        let mut st = gw.state.lock().await;
        // 1. Inline group upsert & update lacking `oc` (no verified oc mapping).
        st.broadcast_change(json!({
            "kind": "chat",
            "op": "upsert",
            "at_ms": ts_ms,
            "chat": {
                "id": "7200903",
                "kind": "group",
                "name": "Group Missing OC",
                "external": false,
                "member_count": 3,
                "bot_count": 1,
                "avatar_ref": "a.c.7200903.v1",
            }
        }));
        st.broadcast_change(json!({
            "kind": "chat",
            "op": "update",
            "at_ms": ts_ms + 1,
            "chat": {
                "id": "7200903",
                "kind": "group",
                "name": "Group Missing OC",
                "external": false,
                "avatar_ref": "a.c.7200903.v1",
            }
        }));
        // 2. Cold group delete where `chats.get` returns `not_found`.
        st.broadcast_change(json!({
            "kind": "chat",
            "op": "delete",
            "at_ms": ts_ms + 2,
            "chat": "7200904",
        }));
        // 3. DM (`p2p`) without `oc` stays canonical and SHOULD emit.
        st.broadcast_change(json!({
            "kind": "chat",
            "op": "upsert",
            "at_ms": ts_ms + 3,
            "chat": {
                "id": "7200905",
                "kind": "p2p",
                "name": "Direct Chat",
                "avatar_ref": "a.c.7200905.v1",
            }
        }));
        push_msg(&mut st, SPACE_ID, "s1", PEER, Some("Bob"));
    }

    let mut seen_spaces = Vec::new();
    let mut got_sentinel = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while !got_sentinel {
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        let batch = tokio::time::timeout(rem, rx.recv()).await.expect("timed out waiting for s1").unwrap();
        let ack_req = AckBatchReq { subscription: batch.subscription, seq: batch.seq };
        for env in batch.events {
            match env.payload {
                InboundEvent::SpaceUpdated(s) => seen_spaces.push(s),
                InboundEvent::MessageCreated(m) if m.locator.source_id.as_ref().map(|x| x.as_str()) == Some("s1") => {
                    got_sentinel = true;
                }
                _ => {}
            }
        }
        let _ = driver.ack(ack_req).await;
    }

    assert_eq!(seen_spaces.len(), 1, "only DM SpaceUpdated should emit before sentinel: {seen_spaces:?}");
    assert_eq!(seen_spaces[0].space_id.as_str(), "7200905");
    assert_eq!(seen_spaces[0].change, SpaceChangeKind::MetadataChanged);
    assert!(
        store::read_json::<HashMap<String, String>>(&dir.path().join(CHAT_MAP_FILE))
            .is_none_or(|m| !m.contains_key("7200903") && !m.contains_key("7200904")),
        "missing oc must never persist numeric IDs in chats.json"
    );

    // Later `op: "update"` carrying `oc_late_903` and the same `avatar_ref` MUST still emit `AvatarChanged`.
    gw.state.lock().await.broadcast_change(json!({
        "kind": "chat",
        "op": "update",
        "at_ms": ts_ms + 10,
        "chat": {
            "id": "7200903",
            "oc": "oc_late_903",
            "kind": "group",
            "name": "Group Missing OC",
            "external": false,
            "avatar_ref": "a.c.7200903.v1",
        }
    }));
    let late =
        recv_n_envelopes(&driver, &mut rx, 1, Duration::from_secs(2), |ev| matches!(ev, InboundEvent::SpaceUpdated(_)))
            .await;
    let InboundEvent::SpaceUpdated(late_ev) = &late[0].1.payload else { unreachable!() };
    assert_eq!(late_ev.space_id.as_str(), "oc_late_903");
    assert_eq!(late_ev.change, SpaceChangeKind::AvatarChanged);

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn chat_upsert_and_delete_preserve_per_chat_fifo_with_pending_chat_queue() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = GatewayState::full();
    state.chats.insert(
        "7200906".to_string(),
        json!({
            "id": "7200906",
            "oc": "oc_fifo_906",
            "kind": "group",
            "name": "FIFO Upsert Group",
            "external": false,
            "member_count": 2,
            "bot_count": 1,
        }),
    );
    state.chats.insert(
        "7200907".to_string(),
        json!({
            "id": "7200907",
            "oc": "oc_fifo_907",
            "kind": "group",
            "name": "FIFO Delete Group",
            "external": false,
            "member_count": 2,
            "bot_count": 1,
        }),
    );
    state.chats.insert(
        "7200908".to_string(),
        json!({
            "id": "7200908",
            "oc": "oc_fifo_908",
            "kind": "group",
            "name": "FIFO Refresh Group",
            "external": false,
            "member_count": 2,
            "bot_count": 1,
        }),
    );

    let gw = MockGateway::start(state).await;
    let mut settings = gw.settings(dir.path());
    settings.timing.realtime_enrich_budget = Duration::from_millis(80);
    settings.timing.call_timeout = Duration::from_secs(5);

    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(settings, stop_rx);
    let _ = driver.hello().await.unwrap();
    gw.wait_for_subscribe_gen(0).await;
    let (_sub, mut rx) = driver.subscribe(SubscribeReq { from: SubscribeFrom::Now }).await.unwrap();

    // Pre-warm `7200908 -> oc_fifo_908` (`avatar = None`) before enabling slow `chats.get`.
    {
        let mut st = gw.state.lock().await;
        push_msg(&mut st, "7200908", "w_fifo", PEER, Some("Bob"));
    }
    let _ = recv_n_messages(&driver, &mut rx, 1, Duration::from_secs(2)).await;

    gw.state.lock().await.chats_get_delay = Some(Duration::from_millis(500));

    // Subcase A: Message `m1` stages in `PendingChatQueue`, then hydrated `upsert` MUST flush `m1` before `SpaceUpdated`.
    {
        let mut st = gw.state.lock().await;
        push_msg(&mut st, "7200906", "m1", PEER, Some("Bob"));
    }
    tokio::time::sleep(Duration::from_millis(130)).await;
    gw.state.lock().await.broadcast_change(json!({
        "kind": "chat",
        "op": "upsert",
        "at_ms": TimestampMs::now_utc().as_i64(),
        "chat": {
            "id": "7200906",
            "oc": "oc_fifo_906",
            "kind": "group",
            "name": "FIFO Upsert Group",
            "external": false,
            "member_count": 2,
            "bot_count": 1,
            "avatar_ref": "a.c.7200906.v1",
        }
    }));
    let sub_a = recv_n_envelopes(&driver, &mut rx, 2, Duration::from_secs(3), |ev| match ev {
        InboundEvent::MessageCreated(m) => m.locator.space_id.as_str() == "oc_fifo_906",
        InboundEvent::SpaceUpdated(s) => s.space_id.as_str() == "oc_fifo_906",
        _ => false,
    })
    .await;
    match (&sub_a[0].1.payload, &sub_a[1].1.payload) {
        (InboundEvent::MessageCreated(m), InboundEvent::SpaceUpdated(s)) => {
            assert_eq!(m.locator.source_id.as_ref().unwrap().as_str(), "m1");
            assert_eq!(s.change, SpaceChangeKind::MetadataChanged);
        }
        other => panic!("Subcase A out of FIFO order: {other:?}"),
    }

    // Subcase B: Cold `m2` then `delete` on `7200907` MUST deliver `[MessageCreated("m2"), SpaceUpdated(Left)]`.
    {
        let mut st = gw.state.lock().await;
        let ts_ms = TimestampMs::now_utc().as_i64();
        push_msg(&mut st, "7200907", "m2", PEER, Some("Bob"));
        st.broadcast_change(json!({
            "kind": "chat",
            "op": "delete",
            "at_ms": ts_ms + 1,
            "chat": "7200907",
        }));
    }
    let sub_b = recv_n_envelopes(&driver, &mut rx, 2, Duration::from_secs(3), |ev| match ev {
        InboundEvent::MessageCreated(m) => m.locator.space_id.as_str() == "oc_fifo_907",
        InboundEvent::SpaceUpdated(s) => s.space_id.as_str() == "oc_fifo_907",
        _ => false,
    })
    .await;
    match (&sub_b[0].1.payload, &sub_b[1].1.payload) {
        (InboundEvent::MessageCreated(m), InboundEvent::SpaceUpdated(s)) => {
            assert_eq!(m.locator.source_id.as_ref().unwrap().as_str(), "m2");
            assert_eq!(s.change, SpaceChangeKind::Left);
        }
        other => panic!("Subcase B out of FIFO order: {other:?}"),
    }

    // Subcase C: Slow bare `upsert` then `m3` on already-warm `7200908` MUST deliver `[SpaceUpdated(AvatarChanged), MessageCreated("m3")]`.
    {
        let mut st = gw.state.lock().await;
        st.chats.insert(
            "7200908".to_string(),
            json!({
                "id": "7200908",
                "oc": "oc_fifo_908",
                "kind": "group",
                "name": "FIFO Refresh Group",
                "external": false,
                "member_count": 2,
                "bot_count": 1,
                "avatar_ref": "a.c.7200908.v2",
            }),
        );
        st.broadcast_change(json!({
            "kind": "chat",
            "op": "upsert",
            "at_ms": TimestampMs::now_utc().as_i64(),
            "chat": "7200908",
        }));
        push_msg(&mut st, "7200908", "m3", PEER, Some("Bob"));
    }
    let sub_c = recv_n_envelopes(&driver, &mut rx, 2, Duration::from_secs(3), |ev| match ev {
        InboundEvent::MessageCreated(m) => m.locator.space_id.as_str() == "oc_fifo_908",
        InboundEvent::SpaceUpdated(s) => s.space_id.as_str() == "oc_fifo_908",
        _ => false,
    })
    .await;
    match (&sub_c[0].1.payload, &sub_c[1].1.payload) {
        (InboundEvent::SpaceUpdated(s), InboundEvent::MessageCreated(m)) => {
            assert_eq!(s.change, SpaceChangeKind::AvatarChanged);
            assert_eq!(m.locator.source_id.as_ref().unwrap().as_str(), "m3");
        }
        other => panic!("Subcase C out of FIFO order: {other:?}"),
    }

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn failed_bare_chat_upsert_preserves_space_cache_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = GatewayState::full();
    state.chats.insert(
        "7200909".to_string(),
        json!({
            "id": "7200909",
            "oc": "oc_cache_909",
            "kind": "group",
            "name": "Keep Cache",
            "external": false,
            "member_count": 3,
            "bot_count": 1,
        }),
    );

    let gw = MockGateway::start(state).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);
    let _ = driver.hello().await.unwrap();
    gw.wait_for_subscribe_gen(0).await;
    let (_sub, mut rx) = driver.subscribe(SubscribeReq { from: SubscribeFrom::Now }).await.unwrap();

    // Warm `SPACE_ID` and `7200909 -> oc_cache_909` (`avatar = None`).
    {
        let mut st = gw.state.lock().await;
        push_msg(&mut st, SPACE_ID, "warm_s", PEER, Some("Bob"));
        push_msg(&mut st, "7200909", "warm_909", PEER, Some("Bob"));
    }
    let _ = recv_n_messages(&driver, &mut rx, 2, Duration::from_secs(2)).await;

    // Next bare `upsert` hits a `chats.get` fault; MUST NOT evict `space_cache`.
    {
        let mut st = gw.state.lock().await;
        st.chats_get_faults.push_back(GatewayFault { code: "upstream".into(), ..GatewayFault::default() });
        st.chats.insert(
            "7200909".to_string(),
            json!({
                "id": "7200909",
                "oc": "oc_cache_909",
                "kind": "group",
                "name": "Keep Cache",
                "external": false,
                "member_count": 3,
                "bot_count": 1,
                "avatar_ref": "a.c.7200909.v2",
            }),
        );
        st.broadcast_change(json!({
            "kind": "chat",
            "op": "upsert",
            "at_ms": TimestampMs::now_utc().as_i64(),
            "chat": "7200909",
        }));
        push_msg(&mut st, SPACE_ID, "marker_after_fault", PEER, Some("Bob"));
    }
    let _ = recv_n_messages(&driver, &mut rx, 1, Duration::from_secs(2)).await;

    // Now the fault has cleared; a subsequent bare `upsert` diffs against preserved `prev_meta` -> `AvatarChanged`.
    gw.state.lock().await.broadcast_change(json!({
        "kind": "chat",
        "op": "upsert",
        "at_ms": TimestampMs::now_utc().as_i64(),
        "chat": "7200909",
    }));
    let updated =
        recv_n_envelopes(&driver, &mut rx, 1, Duration::from_secs(2), |ev| matches!(ev, InboundEvent::SpaceUpdated(_)))
            .await;
    let InboundEvent::SpaceUpdated(s) = &updated[0].1.payload else { unreachable!() };
    assert_eq!(s.space_id.as_str(), "oc_cache_909");
    assert_eq!(s.change, SpaceChangeKind::AvatarChanged, "A4: failed chats.get must preserve prev_meta");
    assert_eq!(
        s.metadata.as_ref().and_then(|m| m.avatar_asset_id.as_ref()).map(|a| a.as_str()),
        Some("a.c.7200909.v2")
    );

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn staged_message_flush_does_not_reset_expired_realtime_enrich_budget() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = GatewayState::full();
    state.chats.insert(
        GRP_INT.to_string(),
        json!({
            "id": GRP_INT,
            "oc": GRP_OC,
            "kind": "group",
            "name": "Staged Budget Group",
            "external": false,
        }),
    );
    state.org_people.insert(
        "u_staged_dir".to_string(),
        json!({
            "id": "u_staged_dir",
            "name": "Staged Dir User",
            "kind": "user",
        }),
    );
    // `chats.get` (240 ms) exceeds the 120 ms realtime budget, staging `m_staged_1`.
    // When flushed after `chats.get` finishes, its original deadline is already exhausted;
    // a fast 40 ms `people.batch` would only resolve `Directory` if flush reset the budget.
    state.chats_get_delay = Some(Duration::from_millis(240));
    state.rpc_delays.insert("people.batch".to_string(), Duration::from_millis(40));

    let gw = MockGateway::start(state).await;
    let mut settings = gw.settings(dir.path());
    settings.timing.realtime_enrich_budget = Duration::from_millis(120);
    settings.timing.sender_miss_ttl = Duration::from_secs(60);

    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(settings, stop_rx);
    let _ = driver.hello().await.unwrap();
    gw.wait_for_subscribe_gen(0).await;
    let (_sub, mut rx) = driver.subscribe(SubscribeReq { from: SubscribeFrom::Now }).await.unwrap();

    {
        let mut st = gw.state.lock().await;
        push_msg(&mut st, GRP_INT, "m_staged_1", "u_staged_dir", None);
    }

    let got1 = recv_n_messages(&driver, &mut rx, 1, Duration::from_secs(2)).await;
    assert_eq!(got1[0].1.locator.space_id.as_str(), GRP_OC);
    assert_eq!(got1[0].1.sender.name_source, Some(NameResolutionSource::Unresolved));
    assert_eq!(got1[0].1.sender.display_name, None);

    // Wait via bounded poll for background `people.batch` warmup to finish and warm NameBook.
    let wait_start = Instant::now();
    loop {
        if gw.state.lock().await.rpc_calls.iter().any(|(m, _)| m == "people.batch") {
            break;
        }
        assert!(
            wait_start.elapsed() < Duration::from_secs(2),
            "timed out waiting for background people.batch completion"
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    let probe_start = Instant::now();
    let mut probe_idx = 0usize;
    loop {
        let msg_id = format!("m_staged_probe_{probe_idx}");
        probe_idx += 1;
        {
            let mut st = gw.state.lock().await;
            push_msg(&mut st, GRP_INT, &msg_id, "u_staged_dir", None);
        }
        let got = recv_n_messages(&driver, &mut rx, 1, Duration::from_secs(1)).await;
        assert_ne!(
            got[0].1.sender.name_source,
            Some(NameResolutionSource::Directory),
            "probe must resolve via CachedRoster rather than issuing another realtime Directory lookup"
        );
        if got[0].1.sender.name_source == Some(NameResolutionSource::CachedRoster) {
            assert_eq!(got[0].1.sender.display_name.as_deref(), Some("Staged Dir User"));
            break;
        }
        assert!(
            probe_start.elapsed() < Duration::from_secs(2),
            "timed out waiting for CachedRoster sender name after background warmup"
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    let people_started = gw.state.lock().await.rpc_started.iter().filter(|(m, _)| m == "people.batch").count();
    assert_eq!(people_started, 1, "expected only one background people.batch call");

    let _ = stop_tx.send(true);
}
