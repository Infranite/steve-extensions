//! Regression tests for non-edit `op = "update"` timestamp handling in `OpenLarkDriver`
//! using 100% synthetic `MockGateway` fixtures (zero real network or organization data).

mod common;

use std::io::Write;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::json;
use steve_channel_api::{AckBatchReq, ChannelDriver, InboundEnvelope, InboundEvent, SubscribeFrom, SubscribeReq};
use steve_plugin_openlark::driver::{NonEditUpdateTimestampMetricsSnapshot, OpenLarkDriver};
use tokio::sync::watch;

use common::{GatewayState, MockGateway, PEER, SPACE_ID};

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
            .with_max_level(tracing::Level::DEBUG)
            .with_ansi(false)
            .try_init();
        buf
    })
}

fn now_utc_ms() -> i64 {
    i64::try_from(SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis()).unwrap()
}

async fn next_edited_envelope(
    driver: &OpenLarkDriver,
    rx: &mut tokio::sync::mpsc::Receiver<steve_channel_api::InboundBatch>,
    label: &str,
) -> InboundEnvelope {
    collect_edited_envelopes(driver, rx, 1, label).await.into_iter().next().unwrap()
}

async fn collect_edited_envelopes(
    driver: &OpenLarkDriver,
    rx: &mut tokio::sync::mpsc::Receiver<steve_channel_api::InboundBatch>,
    expected_count: usize,
    label: &str,
) -> Vec<InboundEnvelope> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut out = Vec::with_capacity(expected_count);
    while out.len() < expected_count {
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        let batch = tokio::time::timeout(rem, rx.recv())
            .await
            .unwrap_or_else(|_| {
                panic!("timed out waiting for inbound batch ({}/{}): {label}", out.len(), expected_count)
            })
            .expect("subscription stream closed");
        let ack_req = AckBatchReq { subscription: batch.subscription, seq: batch.seq };
        for env in batch.events {
            if matches!(env.payload, InboundEvent::MessageEdited(_)) {
                out.push(env);
            }
        }
        driver.ack(ack_req).await.unwrap();
    }
    out
}

#[tokio::test]
async fn non_edit_message_updates_never_fall_back_to_created_ms_or_stale_message_edited_ms() {
    let log_buf = captured_log_buffer();
    let dir = tempfile::tempdir().unwrap();
    let gw = MockGateway::start(GatewayState::full()).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(gw.settings(dir.path()), stop_rx);
    let _hello = driver.hello().await.unwrap();
    gw.wait_for_subscribe_gen(0).await;

    let (_, mut rx) = driver.subscribe(SubscribeReq { from: SubscribeFrom::Now }).await.unwrap();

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
    assert_eq!(ev1.edited_at, env1.received_at);
    assert_ne!(ev1.edited_at.as_i64(), old_created_ms);
    assert!(
        ev1.edited_at.as_i64() >= before_1,
        "echoed created_ms must clamp to feeder_entered_ms: got={}, before={before_1}",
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
    assert_eq!(ev3.edited_at, env3.received_at);
    assert!(ev3.edited_at.as_i64() >= before_3);
    assert_eq!(env3.occurred_at, ev3.edited_at);

    // 4. Delayed non-edit update with valid gateway observation `ch.at_ms` (60 s ago, distinct from
    //    `created_ms`) must be preserved verbatim so real upstream/replay lag remains observable.
    let delayed_60s_ms = now_utc_ms() - 60_000;
    gw.state.lock().await.broadcast_change(json!({
        "kind": "message",
        "op": "update",
        "chat": SPACE_ID,
        "mine": false,
        "at_ms": delayed_60s_ms,
        "message": {
            "id": "7200000000000001004",
            "chat": SPACE_ID,
            "sender": { "id": PEER, "name": "Bob", "kind": "user" },
            "created_ms": old_created_ms,
            "content": { "type": "text", "text": "delayed 60s at_ms update" },
        },
    }));
    let env4 = next_edited_envelope(&driver, &mut rx, "case4_delayed_60s_at_ms_preserved").await;
    let InboundEvent::MessageEdited(ev4) = env4.payload else { unreachable!() };
    assert_eq!(ev4.edited_at.as_i64(), delayed_60s_ms);
    assert_eq!(env4.occurred_at.as_i64(), delayed_60s_ms);
    assert!(env4.received_at.as_i64() - env4.occurred_at.as_i64() >= 59_000);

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
    assert_eq!(ev5.edited_at, env5.received_at);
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

    // 7a. Non-positive `ch.at_ms == 0` is clamped to `feeder_entered_ms`.
    let before_7a = now_utc_ms();
    gw.state.lock().await.broadcast_change(json!({
        "kind": "message",
        "op": "update",
        "chat": SPACE_ID,
        "mine": false,
        "at_ms": 0,
        "message": {
            "id": "7200000000000001007",
            "chat": SPACE_ID,
            "sender": { "id": PEER, "name": "Bob", "kind": "user" },
            "created_ms": old_created_ms,
            "content": { "type": "text", "text": "zero at_ms update" },
        },
    }));
    let env7a = next_edited_envelope(&driver, &mut rx, "case7a_zero_at_ms").await;
    let InboundEvent::MessageEdited(ev7a) = env7a.payload else { unreachable!() };
    assert_eq!(ev7a.edited_at, env7a.received_at);
    assert_eq!(env7a.occurred_at, ev7a.edited_at);
    assert!(ev7a.edited_at.as_i64() >= before_7a);

    // 7b. Negative `ch.at_ms` is clamped to `feeder_entered_ms`.
    let before_7b = now_utc_ms();
    gw.state.lock().await.broadcast_change(json!({
        "kind": "message",
        "op": "update",
        "chat": SPACE_ID,
        "mine": false,
        "at_ms": -5_000,
        "message": {
            "id": "7200000000000001008",
            "chat": SPACE_ID,
            "sender": { "id": PEER, "name": "Bob", "kind": "user" },
            "created_ms": old_created_ms,
            "content": { "type": "text", "text": "negative at_ms update" },
        },
    }));
    let env7b = next_edited_envelope(&driver, &mut rx, "case7b_negative_at_ms").await;
    let InboundEvent::MessageEdited(ev7b) = env7b.payload else { unreachable!() };
    assert_eq!(ev7b.edited_at, env7b.received_at);
    assert_eq!(env7b.occurred_at, ev7b.edited_at);
    assert!(ev7b.edited_at.as_i64() >= before_7b);

    // 8. Future-skewed `ch.at_ms` ahead of `feeder_entered_ms` is clamped to `feeder_entered_ms`.
    let future_at_ms = now_utc_ms() + 60_000;
    gw.state.lock().await.broadcast_change(json!({
        "kind": "message",
        "op": "update",
        "chat": SPACE_ID,
        "mine": false,
        "at_ms": future_at_ms,
        "message": {
            "id": "7200000000000001009",
            "chat": SPACE_ID,
            "sender": { "id": PEER, "name": "Bob", "kind": "user" },
            "created_ms": old_created_ms,
            "content": { "type": "text", "text": "future skew at_ms update" },
        },
    }));
    let env8 = next_edited_envelope(&driver, &mut rx, "case8_future_skew_at_ms").await;
    let InboundEvent::MessageEdited(ev8) = env8.payload else { unreachable!() };
    assert_eq!(ev8.edited_at, env8.received_at);
    assert_eq!(env8.occurred_at, ev8.edited_at);
    assert!(ev8.edited_at.as_i64() < future_at_ms);

    // 9. Reconnect catch-up replay after 1 h offline preserves the 1 h gateway observation time.
    let prev_sub = gw.current_subscribe_gen();
    gw.drop_active_connections();
    gw.wait_for_subscribe_gen(prev_sub).await;
    let hour_ago_ms = now_utc_ms() - 3_600_000;
    gw.state.lock().await.broadcast_change(json!({
        "kind": "message",
        "op": "update",
        "chat": SPACE_ID,
        "mine": false,
        "at_ms": hour_ago_ms,
        "message": {
            "id": "7200000000000001010",
            "chat": SPACE_ID,
            "sender": { "id": PEER, "name": "Bob", "kind": "user" },
            "created_ms": old_created_ms,
            "content": { "type": "text", "text": "1h catchup replay update" },
        },
    }));
    let env9 = next_edited_envelope(&driver, &mut rx, "case9_reconnect_replay_1h_lag_preserved").await;
    let InboundEvent::MessageEdited(ev9) = env9.payload else { unreachable!() };
    assert_eq!(ev9.edited_at.as_i64(), hour_ago_ms);
    assert_eq!(env9.occurred_at.as_i64(), hour_ago_ms);
    assert!(env9.received_at.as_i64() - env9.occurred_at.as_i64() >= 3_599_000);

    assert_eq!(
        driver.non_edit_update_timestamp_metrics(),
        NonEditUpdateTimestampMetricsSnapshot {
            accepted_at_ms: 3,
            fallback_missing: 1,
            clamped_invalid: 2,
            clamped_echo: 2,
            clamped_future_skew: 1,
        }
    );
    let logs = String::from_utf8_lossy(&log_buf.lock().unwrap()).into_owned();
    let has_log = |msg_id: &str, needle: &str| logs.lines().any(|line| line.contains(msg_id) && line.contains(needle));
    assert!(has_log("7200000000000001001", "reason=\"echo\""), "missing echo log in:\n{logs}");
    assert!(has_log("7200000000000001003", "reason=\"missing\""), "missing missing-at_ms log in:\n{logs}");
    assert!(has_log("7200000000000001007", "reason=\"invalid\""), "missing zero invalid log in:\n{logs}");
    assert!(has_log("7200000000000001008", "reason=\"invalid\""), "missing negative invalid log in:\n{logs}");
    assert!(has_log("7200000000000001009", "reason=\"future_skew\""), "missing future_skew log in:\n{logs}");

    let _ = stop_tx.send(true);
}

#[tokio::test]
async fn pending_chat_non_edit_update_preserves_lag_and_clamps_invalid_timestamps() {
    let log_buf = captured_log_buffer();
    let dir = tempfile::tempdir().unwrap();
    let pending_chat_int = "7399900000000000042";
    let pending_chat_oc = "oc_99900000000000042";
    let mut state = GatewayState::full();
    state.chats.insert(
        pending_chat_int.to_string(),
        json!({
            "id": pending_chat_int,
            "oc": pending_chat_oc,
            "kind": "group",
            "name": "Pending Update Chat",
            "external": false,
        }),
    );
    state.chats_get_delay = Some(Duration::from_millis(160));

    let gw = MockGateway::start(state).await;
    let mut settings = gw.settings(dir.path());
    settings.timing.realtime_enrich_budget = Duration::from_millis(40);
    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(settings, stop_rx);
    let _hello = driver.hello().await.unwrap();
    gw.wait_for_subscribe_gen(0).await;

    let (_, mut rx) = driver.subscribe(SubscribeReq { from: SubscribeFrom::Now }).await.unwrap();

    let now = now_utc_ms();
    let old_created_ms = now - 12 * 86_400_000;
    let delayed_60s_ms = now - 60_000;
    let future_ms = now + 60_000;

    {
        let mut st = gw.state.lock().await;
        st.broadcast_change(json!({
            "kind": "message",
            "op": "update",
            "chat": pending_chat_int,
            "mine": false,
            "at_ms": delayed_60s_ms,
            "message": {
                "id": "7200000000000002001",
                "chat": pending_chat_int,
                "sender": { "id": PEER, "name": "Bob", "kind": "user" },
                "created_ms": old_created_ms,
                "content": { "type": "text", "text": "pending delayed 60s" },
            },
        }));
        st.broadcast_change(json!({
            "kind": "message",
            "op": "update",
            "chat": pending_chat_int,
            "mine": false,
            "at_ms": old_created_ms,
            "message": {
                "id": "7200000000000002002",
                "chat": pending_chat_int,
                "sender": { "id": PEER, "name": "Bob", "kind": "user" },
                "created_ms": old_created_ms,
                "content": { "type": "text", "text": "pending echo created_ms" },
            },
        }));
        st.broadcast_change(json!({
            "kind": "message",
            "op": "update",
            "chat": pending_chat_int,
            "mine": false,
            "at_ms": future_ms,
            "message": {
                "id": "7200000000000002003",
                "chat": pending_chat_int,
                "sender": { "id": PEER, "name": "Bob", "kind": "user" },
                "created_ms": old_created_ms,
                "content": { "type": "text", "text": "pending future skew" },
            },
        }));
    }

    let envs = collect_edited_envelopes(&driver, &mut rx, 3, "pending_chat_updates").await;
    assert_eq!(envs.len(), 3);

    let InboundEvent::MessageEdited(ref ev1) = envs[0].payload else { unreachable!() };
    assert_eq!(ev1.target.space_id.as_str(), pending_chat_oc);
    assert_eq!(ev1.edited_at.as_i64(), delayed_60s_ms);
    assert_eq!(envs[0].occurred_at.as_i64(), delayed_60s_ms);

    let InboundEvent::MessageEdited(ref ev2) = envs[1].payload else { unreachable!() };
    assert_eq!(ev2.target.space_id.as_str(), pending_chat_oc);
    assert_eq!(ev2.edited_at, envs[1].received_at);
    assert_eq!(envs[1].occurred_at, envs[1].received_at);
    assert_ne!(ev2.edited_at.as_i64(), old_created_ms);

    let InboundEvent::MessageEdited(ref ev3) = envs[2].payload else { unreachable!() };
    assert_eq!(ev3.target.space_id.as_str(), pending_chat_oc);
    assert_eq!(ev3.edited_at, envs[2].received_at);
    assert_eq!(envs[2].occurred_at, envs[2].received_at);
    assert!(ev3.edited_at.as_i64() < future_ms);

    assert_eq!(
        driver.non_edit_update_timestamp_metrics(),
        NonEditUpdateTimestampMetricsSnapshot {
            accepted_at_ms: 1,
            fallback_missing: 0,
            clamped_invalid: 0,
            clamped_echo: 1,
            clamped_future_skew: 1,
        }
    );
    let logs = String::from_utf8_lossy(&log_buf.lock().unwrap()).into_owned();
    assert!(logs.lines().any(|l| l.contains("7200000000000002002") && l.contains("reason=\"echo\"")));
    assert!(logs.lines().any(|l| l.contains("7200000000000002003") && l.contains("reason=\"future_skew\"")));

    let _ = stop_tx.send(true);
}
