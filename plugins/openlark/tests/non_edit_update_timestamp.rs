//! Regression tests for non-edit `op = "update"` timestamp handling in `OpenLarkDriver`
//! using 100% synthetic `MockGateway` fixtures (zero real network or organization data).

mod common;

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::json;
use steve_channel_api::{AckBatchReq, ChannelDriver, InboundEnvelope, InboundEvent, SubscribeFrom, SubscribeReq};
use steve_plugin_openlark::driver::OpenLarkDriver;
use tokio::sync::watch;

use common::{GatewayState, MockGateway, PEER, SPACE_ID};

fn now_utc_ms() -> i64 {
    i64::try_from(SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis()).unwrap()
}

async fn next_edited_envelope(
    driver: &OpenLarkDriver,
    rx: &mut tokio::sync::mpsc::Receiver<steve_channel_api::InboundBatch>,
    label: &str,
) -> InboundEnvelope {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        let batch = tokio::time::timeout(rem, rx.recv())
            .await
            .unwrap_or_else(|_| panic!("timed out waiting for inbound batch: {label}"))
            .expect("subscription stream closed");
        let ack_req = AckBatchReq { subscription: batch.subscription, seq: batch.seq };
        let mut matched = None;
        for env in batch.events {
            if matched.is_none() && matches!(env.payload, InboundEvent::MessageEdited(_)) {
                matched = Some(env);
            }
        }
        driver.ack(ack_req).await.unwrap();
        if let Some(env) = matched {
            return env;
        }
    }
}

#[tokio::test]
async fn non_edit_message_updates_never_fall_back_to_created_ms_or_stale_message_edited_ms() {
    let dir = tempfile::tempdir().unwrap();
    let gw = MockGateway::start(GatewayState::full()).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);
    let _hello = driver.hello().await.unwrap();
    gw.wait_for_subscribe_gen(0).await;

    let (_, mut rx) = driver.subscribe(SubscribeReq { from: SubscribeFrom::Now }).await.unwrap();

    // Tolerance matching NON_EDIT_UPDATE_CLOCK_SKEW_MS (5 s) + small margin for test scheduling.
    const MAX_ALLOWED_SKEW_MS: i64 = 5_000;

    // 1. Old message with unpatched gateway echoing `at_ms == created_ms` (12 days old) on a non-edit update.
    let now = now_utc_ms();
    let old_created_ms = now - 12 * 86_400_000;
    let before_1 = now_utc_ms();
    gw.state.lock().await.broadcast_change(json!({
        "kind": "message",
        "op": "update",
        "chat": SPACE_ID,
        "mine": false,
        "at_ms": old_created_ms,
        "message": {
            "id": "7200000000000001001",
            "chat": SPACE_ID,
            "sender": { "id": PEER, "name": "Bob", "kind": "user" },
            "created_ms": old_created_ms,
            "content": { "type": "text", "text": "card snapshot refreshed" },
        },
    }));
    let env1 = next_edited_envelope(&driver, &mut rx, "case1_unpatched_created_ms").await;
    let InboundEvent::MessageEdited(ev1) = env1.payload else { unreachable!() };
    assert_eq!(ev1.new_content.plain_fallback, "card snapshot refreshed");
    assert_eq!(env1.occurred_at, ev1.edited_at);
    assert_ne!(ev1.edited_at.as_i64(), old_created_ms);
    assert!(
        ev1.edited_at.as_i64() >= before_1.saturating_sub(MAX_ALLOWED_SKEW_MS),
        "stale at_ms must clamp to feeder time: got={}, before={before_1}",
        ev1.edited_at.as_i64()
    );

    // 2. Old message previously edited 10 days ago receives a non-edit update (`ch.edited_ms` omitted,
    //    patched gateway sends recent `ch.at_ms`). Must use `ch.at_ms`, NOT `msg.edited_ms` (-10 d).
    let stale_prior_edit_ms = now - 10 * 86_400_000;
    let fresh_gw_at_ms = now_utc_ms() - 100;
    gw.state.lock().await.broadcast_change(json!({
        "kind": "message",
        "op": "update",
        "chat": SPACE_ID,
        "mine": false,
        "at_ms": fresh_gw_at_ms,
        "message": {
            "id": "7200000000000001002",
            "chat": SPACE_ID,
            "sender": { "id": PEER, "name": "Bob", "kind": "user" },
            "created_ms": old_created_ms,
            "edited_ms": stale_prior_edit_ms,
            "content": { "type": "text", "text": "card updated after earlier edit" },
        },
    }));
    let env2 = next_edited_envelope(&driver, &mut rx, "case2_prior_edit_fresh_at_ms").await;
    let InboundEvent::MessageEdited(ev2) = env2.payload else { unreachable!() };
    assert_eq!(ev2.edited_at.as_i64(), fresh_gw_at_ms);
    assert_eq!(env2.occurred_at.as_i64(), fresh_gw_at_ms);
    assert_ne!(ev2.edited_at.as_i64(), stale_prior_edit_ms);

    // 3. Non-edit update with `ch.at_ms` and `ch.edited_ms` both omitted uses feeder entry time.
    let before_3 = now_utc_ms();
    gw.state.lock().await.broadcast_change(json!({
        "kind": "message",
        "op": "update",
        "chat": SPACE_ID,
        "mine": false,
        "message": {
            "id": "7200000000000001003",
            "chat": SPACE_ID,
            "sender": { "id": PEER, "name": "Bob", "kind": "user" },
            "created_ms": old_created_ms,
            "edited_ms": stale_prior_edit_ms,
            "content": { "type": "text", "text": "update without timestamps" },
        },
    }));
    let env3 = next_edited_envelope(&driver, &mut rx, "case3_omitted_at_ms").await;
    let InboundEvent::MessageEdited(ev3) = env3.payload else { unreachable!() };
    assert!(ev3.edited_at.as_i64() >= before_3.saturating_sub(MAX_ALLOWED_SKEW_MS));
    assert_eq!(env3.occurred_at, ev3.edited_at);

    // 4. Non-edit update with stale `ch.at_ms` (60 s ago, distinct from `created_ms`) is clamped.
    let before_4 = now_utc_ms();
    gw.state.lock().await.broadcast_change(json!({
        "kind": "message",
        "op": "update",
        "chat": SPACE_ID,
        "mine": false,
        "at_ms": before_4 - 60_000,
        "message": {
            "id": "7200000000000001004",
            "chat": SPACE_ID,
            "sender": { "id": PEER, "name": "Bob", "kind": "user" },
            "created_ms": old_created_ms,
            "content": { "type": "text", "text": "delayed 60s at_ms update" },
        },
    }));
    let env4 = next_edited_envelope(&driver, &mut rx, "case4_stale_60s_at_ms").await;
    let InboundEvent::MessageEdited(ev4) = env4.payload else { unreachable!() };
    assert!(ev4.edited_at.as_i64() >= before_4.saturating_sub(MAX_ALLOWED_SKEW_MS));

    // 5. Even on a freshly created message (100 ms ago), `ch.at_ms == created_ms` is rejected in
    //    favor of `feeder_entered_ms`.
    let recent_created_ms = now_utc_ms() - 100;
    gw.state.lock().await.broadcast_change(json!({
        "kind": "message",
        "op": "update",
        "chat": SPACE_ID,
        "mine": false,
        "at_ms": recent_created_ms,
        "message": {
            "id": "7200000000000001005",
            "chat": SPACE_ID,
            "sender": { "id": PEER, "name": "Bob", "kind": "user" },
            "created_ms": recent_created_ms,
            "content": { "type": "text", "text": "quick card update" },
        },
    }));
    let env5 = next_edited_envelope(&driver, &mut rx, "case5_recent_created_ms_echo").await;
    let InboundEvent::MessageEdited(ev5) = env5.payload else { unreachable!() };
    assert!(ev5.edited_at.as_i64() > recent_created_ms);

    // 6. Genuine historical user edit (`ch.edited_ms = Some(...)`) is preserved verbatim.
    let real_edit_ms = now - 3_600_000;
    gw.state.lock().await.broadcast_change(json!({
        "kind": "message",
        "op": "update",
        "chat": SPACE_ID,
        "mine": false,
        "at_ms": real_edit_ms,
        "edited_ms": real_edit_ms,
        "message": {
            "id": "7200000000000001006",
            "chat": SPACE_ID,
            "sender": { "id": PEER, "name": "Bob", "kind": "user" },
            "created_ms": old_created_ms,
            "edited_ms": real_edit_ms,
            "content": { "type": "text", "text": "genuine user edit" },
        },
    }));
    let env6 = next_edited_envelope(&driver, &mut rx, "case6_real_edit").await;
    let InboundEvent::MessageEdited(ev6) = env6.payload else { unreachable!() };
    assert_eq!(ev6.edited_at.as_i64(), real_edit_ms);
    assert_eq!(env6.occurred_at.as_i64(), real_edit_ms);

    let _ = stop_tx.send(true);
}
