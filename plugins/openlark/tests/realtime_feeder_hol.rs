//! Regression tests proving the openlark realtime inbound feeder never suffers
//! head-of-line blocking behind hanging or unresolvable space / sender-name lookups.

mod common;

use std::collections::HashMap;
use std::time::{Duration, Instant};

use serde_json::json;
use steve_channel_api::{
    AckBatchReq, ChannelDriver, InboundEvent, MessageCreatedEvent, NameResolutionSource, SubscribeFrom, SubscribeReq,
    TimestampMs,
};
use steve_plugin_openlark::chat_map::CHAT_MAP_FILE;
use steve_plugin_openlark::driver::OpenLarkDriver;
use steve_plugin_openlark::store;
use tokio::sync::watch;

use common::{GatewayState, MockGateway, PEER, SPACE_ID, SPACE_OC_ID};

const GRP_INT: &str = "7312345678901234567";
const GRP_OC: &str = "oc_a1b2c3d4e5f60718293a4b5c6d7e8f90";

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

async fn recv_n_messages(
    driver: &OpenLarkDriver,
    rx: &mut tokio::sync::mpsc::Receiver<steve_channel_api::InboundBatch>,
    count: usize,
    timeout: Duration,
) -> Vec<(Instant, MessageCreatedEvent)> {
    let deadline = tokio::time::Instant::now() + timeout;
    let mut out = Vec::with_capacity(count);
    while out.len() < count {
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        let batch = tokio::time::timeout(rem, rx.recv())
            .await
            .unwrap_or_else(|_| {
                panic!("timed out after {timeout:?} waiting for {} messages (got {})", count, out.len())
            })
            .expect("subscription channel closed");
        let ack_req = AckBatchReq { subscription: batch.subscription, seq: batch.seq };
        let arrived = Instant::now();
        for env in batch.events {
            if let InboundEvent::MessageCreated(m) = env.payload {
                out.push((arrived, m));
            }
        }
        let _ = driver.ack(ack_req).await;
    }
    out
}

#[tokio::test]
async fn hanging_people_batch_is_bounded_negatively_cached_and_preserves_order() {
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

    // Repeated message from the negatively cached bot and following message flow immediately after m1.
    assert_eq!(got[0].1.sender.display_name, None);
    assert_eq!(got[0].1.sender.name_source, Some(NameResolutionSource::Unresolved));
    assert_eq!(got[1].1.sender.display_name, None);
    assert_eq!(got[1].1.sender.name_source, Some(NameResolutionSource::Unresolved));
    assert_eq!(got[2].1.sender.display_name.as_deref(), Some("Alice"));
    assert_eq!(got[2].1.sender.name_source, Some(NameResolutionSource::MessageInline));
    assert!(
        got[1].0.duration_since(got[0].0) < Duration::from_millis(120),
        "m2 waited behind m1 instead of hitting negative cache"
    );

    let started_calls = &gw.state.lock().await.rpc_started;
    let people_calls = started_calls.iter().filter(|(m, _)| m == "people.batch").count();
    let member_calls = started_calls.iter().filter(|(m, _)| m == "chats.members").count();
    let history_calls = started_calls.iter().filter(|(m, _)| m == "messages.history").count();
    assert_eq!(people_calls, 1, "timed-out sender must hit negative cache instead of repeating people.batch");
    assert_eq!(member_calls, 0, "people.batch timeout must not trigger background member scan");
    assert_eq!(history_calls, 0, "people.batch timeout must not trigger background history scan");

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
async fn hanging_chats_get_falls_back_within_budget_does_not_pin_and_warms_cache() {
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
    state.chats_get_delay = Some(Duration::from_millis(450));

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
        push_msg(&mut st, GRP_INT, "m1", PEER, Some("Bob"));
        push_msg(&mut st, GRP_INT, "m2", PEER, Some("Bob"));
    }

    let first_two = recv_n_messages(&driver, &mut rx, 2, Duration::from_millis(800)).await;
    let elapsed = started.elapsed();

    assert!(elapsed < Duration::from_millis(350), "feeder waited {elapsed:?} for slow chats.get");
    assert_eq!(first_two[0].1.locator.space_id.as_str(), GRP_INT);
    assert_eq!(first_two[1].1.locator.space_id.as_str(), GRP_INT);
    assert!(first_two[1].0.duration_since(first_two[0].0) < Duration::from_millis(100));
    assert!(
        store::read_json::<HashMap<String, String>>(&dir.path().join(CHAT_MAP_FILE))
            .is_none_or(|m| !m.contains_key(GRP_INT)),
        "timeout fallback must never pin internal id in chats.json"
    );

    // Wait for the single background `chats.get` (450 ms) to complete and warm `chats.json`.
    let warm_deadline = Instant::now() + Duration::from_secs(2);
    loop {
        if let Some(m) = store::read_json::<HashMap<String, String>>(&dir.path().join(CHAT_MAP_FILE))
            && m.get(GRP_INT).map(String::as_str) == Some(GRP_OC)
        {
            break;
        }
        assert!(Instant::now() < warm_deadline, "background chats.get did not warm chats.json in time");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    // Subsequent message resolves canonical `oc_` immediately without another `chats.get`.
    {
        let mut st = gw.state.lock().await;
        push_msg(&mut st, GRP_INT, "m3", PEER, Some("Bob"));
    }
    let third = recv_n_messages(&driver, &mut rx, 1, Duration::from_secs(1)).await;
    assert_eq!(third[0].1.locator.space_id.as_str(), GRP_OC);

    let chats_get_calls = gw.state.lock().await.rpc_started.iter().filter(|(m, _)| m == "chats.get").count();
    assert_eq!(chats_get_calls, 1, "background single-flight must issue only one chats.get");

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
