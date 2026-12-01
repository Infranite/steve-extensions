//! End-to-end tests for dual-entry coexistence, `calendar.v1` Profile, calendar event feed,
//! and the `steve-plugin-openlark-connector` binary contract.

mod common;

use std::io::{BufRead, BufReader};
use std::net::SocketAddr;
use std::process::{Command, Stdio};
use std::time::Duration;

use common::{GRACE, GROUP, GW_TOKEN, HUB_TOKEN, Hub, Rig, now_ms, reason};
use serde_json::{Value, json};
use steve_plugin_openlark::config::Mode;

const DAY_MS: i64 = 86_400_000;

fn enable_calendar(w: &mut common::World) {
    w.features.push("calendar.v1".into());
    w.scopes.push("calendar.read".into());
}

#[tokio::test]
async fn dual_connection_coexists_on_one_gateway_with_isolated_realms_and_feeds() {
    let rig = Rig::with(enable_calendar).await;
    let mut peer = rig.spawn_peer(Mode::Connector).await;

    let mut ch = Hub::connect(rig.addr, "/ws", Some(HUB_TOKEN)).await.unwrap();
    let ch_hello = ch.hello().await.unwrap();
    assert_eq!(ch_hello["server"]["name"], "steve-plugin-openlark");
    assert!(ch_hello.get("connector").is_none(), "channel must preserve non-connector handshake");
    assert!(ch_hello["realm"].as_str().unwrap().starts_with("lark-"));
    assert!(!ch_hello["realm"].as_str().unwrap().starts_with("lark-conn-"));

    let mut conn = Hub::connect(peer.addr, "/ws", Some(HUB_TOKEN)).await.unwrap();
    let conn_hello = conn.hello().await.unwrap();
    assert_eq!(conn_hello["server"]["name"], "steve-plugin-openlark-connector");
    assert!(conn_hello["realm"].as_str().unwrap().starts_with("lark-conn-"));
    assert_ne!(ch_hello["realm"], conn_hello["realm"]);
    assert_eq!(conn_hello["write_policy"], "forbidden");
    assert_eq!(conn_hello["connector"]["version"], 2);
    assert_eq!(conn_hello["connector"]["id"], "openlark");
    let ops: Vec<&str> =
        conn_hello["connector"]["operations"].as_array().unwrap().iter().filter_map(|o| o["name"].as_str()).collect();
    assert_eq!(ops, vec!["people_search", "people_batch", "people_get"]);
    assert_eq!(
        conn_hello["connector"]["profiles"],
        json!([{"id": "calendar.v1", "caps": ["cal.read"], "features": ["instances", "ical_uid"]}])
    );
    assert_eq!(
        conn_hello["connector"]["events"],
        json!([
            "calendar.event.upsert",
            "calendar.event.delete",
            "calendar.event.rsvp",
            "calendar.sync",
            "calendar.reminder"
        ])
    );

    let me_ch = ch.call("me.get", json!({})).await.unwrap();
    let me_conn = conn.call("me.get", json!({})).await.unwrap();
    assert_eq!(me_ch["realm"], ch_hello["realm"]);
    assert_eq!(me_conn["realm"], conn_hello["realm"]);

    // Surface isolation: IM methods stay unsupported on connector; profile.call unsupported on channel.
    for (method, params) in [
        ("chats.get", json!({"chat_id": "oc_1"})),
        ("messages.history", json!({"chat_id": "oc_1", "limit": 10})),
        ("messages.send", json!({"chat_id": "oc_1", "key": "k1", "text": "hi"})),
    ] {
        let err = conn.call(method, params).await.unwrap_err();
        assert_eq!(reason(&err), "unsupported", "{method} must not exist on connector");
    }
    let ch_profile_err = ch
        .call("profile.call", json!({"profile": "calendar.v1", "method": "cal.calendars.list", "arguments": {}}))
        .await
        .unwrap_err();
    assert_eq!(reason(&ch_profile_err), "unsupported");
    let ch_conn_err =
        ch.call("connector.call", json!({"name": "people_search", "arguments": {"query": "Ada"}})).await.unwrap_err();
    assert_eq!(reason(&ch_conn_err), "unsupported");

    ch.subscribe_now().await;
    conn.subscribe_now().await;

    let now = now_ms();
    rig.fake().post(GROUP, GRACE, "hello im");
    rig.fake().append(json!({
        "kind": "calendar",
        "op": "upsert",
        "object_id": "event/ev_1",
        "at_ms": now,
    }));

    let ch_items = ch.items(1).await;
    assert_eq!(ch_items[0]["type"], "message");
    assert_eq!(ch_items[0]["message"]["text"], "hello im");
    assert!(!ch.gets("changes.batch", Duration::from_millis(150)).await);

    let conn_items = conn.items(1).await;
    assert_eq!(conn_items[0]["type"], "event");
    assert_eq!(conn_items[0]["event_type"], "calendar.event.upsert");
    assert_eq!(conn_items[0]["topic_id"], "ev_1");
    assert!(!conn.gets("changes.batch", Duration::from_millis(150)).await);

    peer.stop().await;
}

#[tokio::test]
async fn calendar_v1_profile_maps_calendars_chunks_ranges_and_reads_events() {
    let t0 = 1_700_000_000_000_i64;
    let occ_ms = t0 + 60 * DAY_MS - 1_800_000;
    let occ_id = format!("ev_series@{occ_ms}");

    let rig = Rig::start_connector(|w| {
        enable_calendar(w);
        w.calendars = vec![
            json!({
                "id": "c_room",
                "name": "Boardroom",
                "kind": "resource",
                "role": "free_busy",
                "own": false,
                "shown": false,
            }),
            json!({
                "id": "c_col",
                "name": "Grace's Calendar",
                "kind": "other",
                "role": "reader",
                "own": false,
                "shown": true,
                "color": 0x112233_i32,
            }),
            json!({
                "id": "c_own",
                "name": "Primary",
                "kind": "primary",
                "role": "owner",
                "own": true,
                "shown": true,
                "timezone": "Asia/Shanghai",
                "color": -1_i32,
            }),
        ];
        w.calendar_events = vec![
            json!({
                "id": "ev_series",
                "occurrence_start_ms": occ_ms,
                "key": {"calendar": "c_own", "uid": "uid-series", "original_time_ms": 0},
                "calendar": "c_own",
                "start_ms": occ_ms,
                "end_ms": t0 + 60 * DAY_MS + 3_600_000,
                "all_day": false,
                "timezone": "Asia/Shanghai",
                "recurring": true,
                "status": "confirmed",
                "rsvp": "accept",
                "free": false,
            }),
            json!({
                "id": "ev_allday",
                "key": {"calendar": "c_own", "uid": "uid-allday", "original_time_ms": 0},
                "calendar": "c_own",
                "title": "Leap Day",
                "start_ms": 1_582_934_400_000_i64,
                "end_ms": 1_582_934_400_000_i64,
                "all_day": true,
                "timezone": "UTC",
                "status": "tentative",
                "rsvp": "decline",
                "free": false,
            }),
            json!({
                "id": "ev_far",
                "key": {"calendar": "c_own", "uid": "uid-far", "original_time_ms": 0},
                "calendar": "c_own",
                "title": "Quarter Review",
                "start_ms": t0 + 190 * DAY_MS,
                "end_ms": t0 + 190 * DAY_MS + 3_600_000,
                "all_day": false,
                "status": "confirmed",
                "rsvp": "removed",
                "free": false,
            }),
        ];
        w.calendar_event_details.insert(
            occ_id.clone(),
            json!({
                "id": "ev_series",
                "occurrence_start_ms": occ_ms,
                "key": {"calendar": "c_own", "uid": "uid-series", "original_time_ms": 0},
                "calendar": "c_own",
                "title": "Weekly Sync",
                "start_ms": occ_ms,
                "end_ms": t0 + 60 * DAY_MS + 3_600_000,
                "all_day": false,
                "timezone": "Asia/Shanghai",
                "recurring": true,
                "status": "confirmed",
                "rsvp": "accept",
                "free": false,
                "description": "Agenda notes",
                "organizer": {"id": "a_2", "kind": "user", "user": GRACE, "name": "Grace", "email": "grace@example.com", "status": "accept", "organizer": true},
                "attendees": [
                    {"id": "a_1", "kind": "user", "user": "1", "name": "Ada", "email": "Ada@Example.com", "status": "tentative", "optional": true}
                ],
                "rooms": [],
                "reminders": [15],
                "visibility": "default",
                "guests": {"invite": true, "modify": true, "see_others": true},
                "video_meeting": {"url": "https://vc.example.com/j/999"},
                "can": {"modify": true, "organize": false},
            }),
        );
    })
    .await;

    let mut hub = rig.hub().await;

    let cals = hub
        .call("profile.call", json!({"profile": "calendar.v1", "method": "cal.calendars.list", "arguments": {}}))
        .await
        .unwrap();
    let list = cals["calendars"].as_array().unwrap();
    assert_eq!(list.len(), 2, "resource calendar must be filtered out: {list:?}");
    assert_eq!(list[0]["id"], "c_own");
    assert_eq!(list[0]["owner"]["self"], true);
    assert_eq!(list[0]["color"], "#ffffff");
    assert_eq!(list[1]["id"], "c_col");
    assert_eq!(list[1]["owner"]["self"], false);
    assert_eq!(list[1]["color"], "#112233");

    let events_res = hub
        .call(
            "profile.call",
            json!({
                "profile": "calendar.v1",
                "method": "cal.events.list",
                "arguments": {"calendar": "c_own", "from_ms": t0, "to_ms": t0 + 210 * DAY_MS},
            }),
        )
        .await
        .unwrap();
    let events = events_res["events"].as_array().unwrap();
    assert_eq!(events.len(), 2, "allday sits outside [t0, t0+210d]; boundary series is deduplicated: {events:?}");
    assert_eq!(events[0]["id"], occ_id);
    assert!(events[0].get("title").is_none());
    assert_eq!(events[0]["series_id"], "ev_series");
    assert_eq!(events[0]["original_start"], occ_ms.to_string());
    assert_eq!(events[0]["my_rsvp"], "accepted");
    assert_eq!(events[1]["id"], "ev_far");
    assert_eq!(events[1]["my_rsvp"], "declined");

    // Verify 210-day range was chunked into >= 4 gateway calls each <= 62 days.
    let gw_list_calls: Vec<Value> =
        rig.fake().w().calls.iter().filter(|(m, _)| m == "calendar.events.list").map(|(_, p)| p.clone()).collect();
    assert!(gw_list_calls.len() >= 4, "expected chunked calls, got {}", gw_list_calls.len());
    for call in gw_list_calls {
        let span = call["end_ms"].as_i64().unwrap() - call["start_ms"].as_i64().unwrap();
        assert!(span <= 62 * DAY_MS);
    }

    // All-day event around Feb 29, 2020.
    let allday_res = hub
        .call(
            "profile.call",
            json!({
                "profile": "calendar.v1",
                "method": "cal.events.list",
                "arguments": {"calendar": "c_own", "from_ms": 1_582_800_000_000_i64, "to_ms": 1_583_100_000_000_i64},
            }),
        )
        .await
        .unwrap();
    let allday = &allday_res["events"].as_array().unwrap()[0];
    assert_eq!(allday["start"]["date"], "2020-02-29");
    assert_eq!(allday["end"]["date"], "2020-03-01");
    assert_eq!(allday["my_rsvp"], "declined");

    // Partial failure in `failed_calendars` surfaces as `upstream_unavailable` instead of silent empty diff.
    rig.fake().w().failed_calendars = vec!["c_own".into()];
    let partial_err = hub
        .call(
            "profile.call",
            json!({
                "profile": "calendar.v1",
                "method": "cal.events.list",
                "arguments": {"calendar": "c_own", "from_ms": t0, "to_ms": t0 + 10 * DAY_MS},
            }),
        )
        .await
        .unwrap_err();
    assert_eq!(reason(&partial_err), "upstream_unavailable");
    rig.fake().w().failed_calendars.clear();

    // `cal.events.get` decodes `<id>@<occ_ms>` and handles missing events as `null`.
    let got = hub
        .call(
            "profile.call",
            json!({
                "profile": "calendar.v1",
                "method": "cal.events.get",
                "arguments": {"calendar": "c_own", "event": occ_id},
            }),
        )
        .await
        .unwrap();
    let ev = &got["event"];
    assert_eq!(ev["id"], occ_id);
    assert_eq!(ev["can_modify"], true);
    assert_eq!(ev["meeting_url"], "https://vc.example.com/j/999");
    assert_eq!(ev["attendees"][0]["self"], true);
    assert_eq!(ev["attendees"][0]["rsvp"], "tentative");
    assert_eq!(ev["attendees"][0]["optional"], true);

    let gw_get = rig.fake().w().calls.iter().rfind(|(m, _)| m == "calendar.events.get").unwrap().1.clone();
    assert_eq!(gw_get["event"], "ev_series");
    assert_eq!(gw_get["occurrence_start_ms"], occ_ms);

    let missing = hub
        .call(
            "profile.call",
            json!({
                "profile": "calendar.v1",
                "method": "cal.events.get",
                "arguments": {"calendar": "c_own", "event": "no_such_event"},
            }),
        )
        .await
        .unwrap();
    assert_eq!(missing["event"], Value::Null);
}

#[tokio::test]
async fn connector_without_calendar_scope_exposes_empty_profile_and_idle_feed() {
    let rig = Rig::start_connector(|w| {
        w.features.push("calendar.v1".into());
        // Intentionally omit `calendar.read` scope.
    })
    .await;

    let mut hub = Hub::connect(rig.addr, "/ws", Some(HUB_TOKEN)).await.unwrap();
    let hello = hub.hello().await.unwrap();
    assert_eq!(hello["connector"]["profiles"], json!([]));
    assert_eq!(hello["connector"]["events"], json!([]));

    let profile_err = hub
        .call("profile.call", json!({"profile": "calendar.v1", "method": "cal.calendars.list", "arguments": {}}))
        .await
        .unwrap_err();
    assert_eq!(reason(&profile_err), "unsupported");

    hub.subscribe_now().await;
    assert!(!hub.gets("changes.batch", Duration::from_millis(150)).await);
    assert!(hub.call("ping", json!({"time_ms": now_ms()})).await.is_ok());

    let bad_cursor = hub.call("changes.subscribe", json!({"from": {"cursor": "c1:any:1:1"}})).await.unwrap_err();
    assert_eq!(reason(&bad_cursor), "unknown_cursor");
}

#[tokio::test]
async fn connector_event_feed_clamps_reminder_time_and_isolates_cursors() {
    let rig = Rig::start_connector(enable_calendar).await;
    let mut hub = rig.hub().await;
    hub.subscribe_now().await;

    let now = now_ms();
    let future_start = now + 72 * 3_600_000;
    rig.fake().append(json!({"kind": "calendar", "op": "upsert", "object_id": "event/e1", "at_ms": now}));
    rig.fake().append(json!({"kind": "calendar", "op": "update", "object_id": "event/e2", "at_ms": now + 10}));
    rig.fake().append(json!({"kind": "calendar", "op": "delete", "object_id": "event/e3", "at_ms": now + 20}));
    rig.fake().append(json!({"kind": "calendar", "op": "update", "object_id": "calendar/c1", "at_ms": now + 30}));
    rig.fake().append(json!({"kind": "calendar", "op": "upsert", "object_id": "reminder/e4", "at_ms": future_start}));

    let batch = hub.batch_with_items().await;
    let mut cursor = batch["cursor"].as_str().unwrap().to_string();
    assert!(cursor.starts_with("c1:"));
    let mut items = batch["items"].as_array().unwrap().clone();
    while items.len() < 5 {
        let next = hub.batch_with_items().await;
        cursor = next["cursor"].as_str().unwrap().to_string();
        items.extend(next["items"].as_array().unwrap().iter().cloned());
    }
    assert_eq!(items[0]["event_type"], "calendar.event.upsert");
    assert_eq!(items[1]["event_type"], "calendar.event.rsvp");
    assert_eq!(items[2]["event_type"], "calendar.event.delete");
    assert_eq!(items[3]["event_type"], "calendar.sync");
    assert_eq!(items[3]["conversation_id"], "c1");
    assert_eq!(items[4]["event_type"], "calendar.reminder");
    assert!(items[4]["occurred_ms"].as_i64().unwrap() <= now + 60_000);
    assert_eq!(items[4]["payload"]["event_start_ms"], future_start);
    drop(hub);

    // Reconnect and verify cursor namespace isolation and exact resume.
    let mut hub2 = rig.hub().await;
    let channel_cursor_err =
        hub2.call("changes.subscribe", json!({"from": {"cursor": "1:abcd:1:1"}})).await.unwrap_err();
    assert_eq!(reason(&channel_cursor_err), "unknown_cursor");

    let resumed = hub2.call("changes.subscribe", json!({"from": {"cursor": cursor}})).await.unwrap();
    assert_eq!(resumed["resumed"], true);

    rig.fake().append(json!({"kind": "calendar", "op": "upsert", "object_id": "event/e5", "at_ms": now_ms()}));
    let next_items = hub2.items(1).await;
    assert_eq!(next_items[0]["topic_id"], "e5");
}

#[tokio::test]
async fn connector_binary_speaks_connector_v2_and_stops_when_supervised_stdin_closes() {
    let gw = common::Gateway::start(enable_calendar).await;
    let dir = tempfile::tempdir().unwrap();
    let token_file = dir.path().join("hub-token");
    let config_file = dir.path().join("config.json");
    let data_dir = dir.path().join("data");
    std::fs::write(&token_file, format!("{HUB_TOKEN}\n")).unwrap();
    std::fs::write(
        &config_file,
        json!({
            "gateway_url": format!("ws://{}", gw.addr),
            "gateway_token": GW_TOKEN,
        })
        .to_string(),
    )
    .unwrap();
    std::fs::create_dir_all(&data_dir).unwrap();

    let mut child = Command::new(env!("CARGO_BIN_EXE_steve-plugin-openlark-connector"))
        .args([
            "--listen",
            "127.0.0.1:0",
            "--token-file",
            token_file.to_str().unwrap(),
            "--config",
            config_file.to_str().unwrap(),
            "--data",
            data_dir.to_str().unwrap(),
            "--supervised",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn connector binary");

    let stderr = child.stderr.take().unwrap();
    let (addr_tx, addr_rx) = tokio::sync::oneshot::channel::<SocketAddr>();
    let stderr_drain = std::thread::spawn(move || {
        let mut tx = Some(addr_tx);
        let mut captured = String::new();
        for line in BufReader::new(stderr).lines().map_while(Result::ok) {
            captured.push_str(&line);
            captured.push('\n');
            if let Some(rest) = line.split("ws://").nth(1)
                && let Some(host_port) = rest.split("/ws").next()
                && let Ok(addr) = host_port.parse::<SocketAddr>()
                && let Some(sender) = tx.take()
            {
                let _ = sender.send(addr);
            }
        }
        captured
    });
    let addr = addr_rx.await.expect("connector binary exited before logging ws listen address");

    let mut hub = Hub::connect(addr, "/ws", Some(HUB_TOKEN)).await.unwrap();
    let hello = hub.hello().await.unwrap();
    assert_eq!(hello["server"]["name"], "steve-plugin-openlark-connector");
    assert_eq!(hello["connector"]["version"], 2);
    drop(hub);

    // Closing supervised stdin triggers clean process exit.
    drop(child.stdin.take());
    let status = tokio::task::spawn_blocking(move || child.wait()).await.unwrap().unwrap();
    let logs = stderr_drain.join().unwrap_or_default();
    assert!(status.success(), "expected clean exit on stdin close, got {status:?}\n{logs}");
}

#[tokio::test]
async fn connector_feed_delivers_old_at_ms_deletes_advances_empty_batches_and_keeps_gap_non_zero() {
    let rig = Rig::start_connector(enable_calendar).await;
    let mut hub = rig.hub().await;
    let sub = hub.subscribe_now().await;
    let watermark_ms = sub["watermark_ms"].as_i64().unwrap();

    // Real-time event delete & series update with older `at_ms` must NOT be dropped, and `occurred_ms >= watermark_ms`.
    rig.fake().append(json!({
        "kind": "calendar",
        "op": "delete",
        "object_id": "event/ev_old",
        "at_ms": watermark_ms - 3_600_000,
    }));
    rig.fake().append(json!({
        "kind": "calendar",
        "op": "upsert",
        "object_id": "event/ev_series",
        "at_ms": watermark_ms - 500,
    }));
    let items = hub.items(2).await;
    assert_eq!(items[0]["event_type"], "calendar.event.delete");
    assert_eq!(items[0]["topic_id"], "ev_old");
    assert!(items[0]["occurred_ms"].as_i64().unwrap() >= watermark_ms);
    assert_eq!(items[1]["event_type"], "calendar.event.upsert");
    assert_eq!(items[1]["topic_id"], "ev_series");
    assert!(items[1]["occurred_ms"].as_i64().unwrap() >= watermark_ms);

    // A batch whose items are all filtered still emits an empty batch advancing `seq` and `cursor`.
    rig.fake().append(json!({
        "kind": "calendar",
        "op": "upsert",
        "object_id": "unknown/ignored",
        "at_ms": now_ms(),
    }));
    let empty_batch = hub.batch().await;
    assert_eq!(empty_batch["items"], json!([]));
    assert_eq!(empty_batch["seq"], 3);
    hub.ack(&empty_batch).await.unwrap();
    let empty_cursor = empty_batch["cursor"].as_str().unwrap().to_string();

    // Future reminder start time must not pollute cursor `whole_at_ms`, and subsequent gap stays non-zero width.
    let future_start = now_ms() + 72 * 3_600_000;
    rig.fake().append(json!({
        "kind": "calendar",
        "op": "upsert",
        "object_id": "reminder/ev_fut",
        "at_ms": future_start,
    }));
    let rem_batch = hub.batch_with_items().await;
    let rem_cursor = rem_batch["cursor"].as_str().unwrap().to_string();
    let mut parts = rem_cursor.split(':');
    assert_eq!(parts.next(), Some("c1"));
    let tag = parts.next().unwrap().to_string();
    let _seq = parts.next().unwrap();
    let cursor_at_ms: i64 = parts.next().unwrap().parse().unwrap();
    assert!(cursor_at_ms <= now_ms() + 5_000, "cursor time polluted by +72h reminder: {rem_cursor}");

    rig.fake().append(json!({"kind": "gap"}));
    let gap_items = hub.items(1).await;
    assert_eq!(gap_items[0]["type"], "gap");
    let from_ms = gap_items[0]["from_ms"].as_i64().unwrap();
    let to_ms = gap_items[0]["to_ms"].as_i64().unwrap();
    assert!(from_ms >= 0 && from_ms < to_ms, "gap collapsed to zero width or negative: {:?}", gap_items[0]);
    drop(hub);

    // Resuming from the empty-batch cursor succeeds and negative cursor timestamps are rejected.
    let mut hub2 = rig.hub().await;
    let neg_cursor = format!("c1:{tag}:1:-5");
    let neg_err = hub2.call("changes.subscribe", json!({"from": {"cursor": neg_cursor}})).await.unwrap_err();
    assert_eq!(reason(&neg_err), "unknown_cursor");

    let resumed = hub2.call("changes.subscribe", json!({"from": {"cursor": empty_cursor}})).await.unwrap();
    assert_eq!(resumed["resumed"], true);
    assert_eq!(resumed["next_seq"], 4);
}

#[tokio::test]
async fn connector_mode_rejects_http_media_route_while_channel_serves_it() {
    let rig = Rig::start_connector(|w| {
        enable_calendar(w);
        w.scopes.push("messages.read".into());
        w.features.push("media.v1".into());
        w.media.insert("m.7.501.abc".into(), common::Media::file("text/plain", b"secret-im-payload"));
    })
    .await;
    let mut ch_peer = rig.spawn_peer(Mode::Channel).await;

    let http = reqwest::Client::new();
    let conn_url = rig.media_url("m.7.501.abc");
    let conn_authed = http.get(&conn_url).bearer_auth(HUB_TOKEN).send().await.unwrap();
    assert_eq!(conn_authed.status(), 404);
    assert!(conn_authed.bytes().await.unwrap().is_empty());

    let conn_unauthed = http.get(&conn_url).send().await.unwrap();
    assert_eq!(conn_unauthed.status(), 404);

    let ch_url = format!("http://{}/v1/media/m.7.501.abc", ch_peer.addr);
    let ch_authed = http.get(&ch_url).bearer_auth(HUB_TOKEN).send().await.unwrap();
    assert_eq!(ch_authed.status(), 200);
    assert_eq!(ch_authed.bytes().await.unwrap().as_ref(), b"secret-im-payload");

    ch_peer.stop().await;
}

#[tokio::test]
async fn connector_maps_colleague_primary_as_shared_and_falls_back_to_enterprise_email_and_en_name() {
    let rig = Rig::start_connector(|w| {
        enable_calendar(w);
        w.users.insert(
            common::ME.into(),
            json!({
                "id": common::ME,
                "en_name": "Ada Lovelace",
                "enterprise_email": "Ada@Corp.Example",
                "union_id": "on_ada",
                "tenant_id": common::TENANT,
            }),
        );
        w.calendars = vec![
            json!({"id": "c_own", "name": "Mine", "kind": "primary", "role": "owner", "own": true, "shown": true}),
            json!({"id": "c_col_prim", "name": "Colleague Primary", "kind": "primary", "role": "free_busy", "own": false, "shown": true}),
            json!({"id": "c_google", "name": "External", "kind": "google", "role": "reader", "own": false, "shown": true}),
        ];
        w.calendar_event_details.insert(
            "ev_ent".into(),
            json!({
                "id": "ev_ent",
                "key": {"calendar": "c_own", "uid": "uid-ent", "original_time_ms": 0},
                "calendar": "c_own",
                "title": "Sync",
                "start_ms": 1_700_000_000_000_i64,
                "end_ms": 1_700_003_600_000_i64,
                "all_day": false,
                "status": "confirmed",
                "rsvp": "accept",
                "attendees": [
                    {"id": "a_1", "kind": "user", "email": "ADA@CORP.EXAMPLE", "name": "Ada", "status": "accept"}
                ],
                "can": {"modify": true},
            }),
        );
    })
    .await;

    let mut hub = rig.hub().await;
    let cals = hub
        .call("profile.call", json!({"profile": "calendar.v1", "method": "cal.calendars.list", "arguments": {}}))
        .await
        .unwrap();
    let list = cals["calendars"].as_array().unwrap();
    assert_eq!(list.len(), 3);
    assert_eq!(list[0]["id"], "c_own");
    assert_eq!(list[0]["kind"], "primary");
    assert_eq!(list[0]["owner"]["self"], true);
    assert_eq!(list[0]["owner"]["email"], "ada@corp.example");
    assert_eq!(list[0]["owner"]["name"], "Ada Lovelace");

    assert_eq!(list[1]["id"], "c_col_prim");
    assert_eq!(list[1]["kind"], "shared");
    assert_eq!(list[1]["owner"]["self"], false);

    assert_eq!(list[2]["id"], "c_google");
    assert_eq!(list[2]["kind"], "subscribed");
    assert_eq!(list[2]["owner"]["self"], false);

    let got = hub
        .call(
            "profile.call",
            json!({"profile": "calendar.v1", "method": "cal.events.get", "arguments": {"calendar": "c_own", "event": "ev_ent"}}),
        )
        .await
        .unwrap();
    assert_eq!(got["event"]["attendees"][0]["self"], true);
}

#[test]
fn connector_binary_help_describes_connector_mode() {
    let conn_out = Command::new(env!("CARGO_BIN_EXE_steve-plugin-openlark-connector")).arg("--help").output().unwrap();
    assert!(conn_out.status.success());
    let conn_help = String::from_utf8_lossy(&conn_out.stdout);
    assert!(conn_help.contains("steve-plugin-openlark-connector"), "{conn_help}");
    assert!(conn_help.contains("Steve connector plugin"), "{conn_help}");
    assert!(!conn_help.contains("Steve channel plugin"), "{conn_help}");

    let ch_out = Command::new(env!("CARGO_BIN_EXE_steve-plugin-openlark")).arg("--help").output().unwrap();
    assert!(ch_out.status.success());
    let ch_help = String::from_utf8_lossy(&ch_out.stdout);
    assert!(ch_help.contains("steve-plugin-openlark"), "{ch_help}");
    assert!(ch_help.contains("Steve channel plugin"), "{ch_help}");
}

fn enable_all_domains(w: &mut common::World) {
    w.features = vec![
        "changes.v1",
        "calendar.v1",
        "search.v1",
        "docs.v1",
        "tasks.v1",
        "meetings.v1",
        "approval.v1",
        "mail.v1",
        "okr.v1",
        "org.v1",
    ]
    .into_iter()
    .map(str::to_string)
    .collect();
    w.scopes = vec![
        "calendar.read",
        "search.read",
        "docs.read",
        "tasks.read",
        "meetings.read",
        "approvals.read",
        "mail.read",
        "okr.read",
        "people.read",
        "org.read",
        "messages.send",
        "calendar.write",
    ]
    .into_iter()
    .map(str::to_string)
    .collect();
    w.write_mode = Some("open".into());
}

#[tokio::test]
async fn connector_operations_gate_by_feature_and_scope_while_keeping_write_policy_forbidden() {
    // 1. Calendar-only connector exposes zero multi-domain ops.
    let cal_only = Rig::start_connector(|w| {
        w.features = vec!["changes.v1".into(), "calendar.v1".into()];
        w.scopes = vec!["calendar.read".into()];
    })
    .await;
    let mut hub = Hub::connect(cal_only.addr, "/ws", Some(HUB_TOKEN)).await.unwrap();
    let hello = hub.hello().await.unwrap();
    assert_eq!(hello["connector"]["operations"], json!([]));
    assert_eq!(hello["write_policy"], "forbidden");
    let err =
        hub.call("connector.call", json!({"name": "people_search", "arguments": {"query": "Ada"}})).await.unwrap_err();
    assert_eq!(reason(&err), "unsupported");

    // 2. org.v1 splits cleanly between `people.read` (3 ops) and `org.read` (10 ops).
    let org_only = Rig::start_connector(|w| {
        w.features = vec!["changes.v1".into(), "org.v1".into()];
        w.scopes = vec!["org.read".into()];
    })
    .await;
    let mut hub = org_only.hub().await;
    let hello = Hub::connect(org_only.addr, "/ws", Some(HUB_TOKEN)).await.unwrap().hello().await.unwrap();
    let ops: Vec<&str> =
        hello["connector"]["operations"].as_array().unwrap().iter().filter_map(|o| o["name"].as_str()).collect();
    assert_eq!(ops.len(), 10);
    assert!(ops.contains(&"org_root"));
    assert!(!ops.contains(&"people_get"));
    let denied =
        hub.call("connector.call", json!({"name": "people_search", "arguments": {"query": "Ada"}})).await.unwrap_err();
    assert_eq!(reason(&denied), "unsupported");

    // 3. Full 8 domains + open write scopes still advertise read-only ops and `write_policy: "forbidden"`.
    let full = Rig::start_connector(enable_all_domains).await;
    let mut full_hub = Hub::connect(full.addr, "/ws", Some(HUB_TOKEN)).await.unwrap();
    let full_hello = full_hub.hello().await.unwrap();
    assert_eq!(full_hello["write_policy"], "forbidden");
    let full_ops = full_hello["connector"]["operations"].as_array().unwrap();
    assert_eq!(full_ops.len(), 57);
    for op in full_ops {
        assert_ne!(op["capability"], "write");
        assert_eq!(op["annotations"]["readOnlyHint"], Value::Bool(true));
        assert_eq!(op["annotations"]["steve"]["asYou"], Value::Bool(false));
    }
}

#[tokio::test]
async fn connector_search_to_reference_to_read_roundtrips_across_all_eight_domains() {
    let rig = Rig::start_connector(|w| {
        enable_all_domains(w);
        w.rpc_results.insert(
            "search.messages".into(),
            json!({"items": [{"message": "m1", "chat": "c1", "sender": GRACE, "sender_name": "Grace", "snippet": "hi"}]}),
        );
        w.rpc_results.insert(
            "search.mentions".into(),
            json!({"items": [{"message": "m2", "chat": "c1", "sender": GRACE, "sender_name": "Grace"}]}),
        );
        w.rpc_results.insert("search.chats".into(), json!({"items": [{"chat": "7", "name": "Design", "member": true}]}));
        w.rpc_results.insert(
            "search.docs".into(),
            json!({"items": [
                {"id": "d1", "kind": "doc", "doc_type": "docx", "title": "Spec", "url": "https://acme.feishu.cn/docx/doccn1", "token": "doccn1", "owner": GRACE, "owner_name": "Grace", "space": "sp1", "space_name": "Eng"},
                {"id": "f1", "kind": "doc", "doc_type": "folder", "title": "Folder A", "token": "fld1"}
            ]}),
        );

        w.rpc_results.insert(
            "docs.recent".into(),
            json!({"items": [
                {"id": "n1", "token": "shtcn1", "title": "Budget", "url": "javascript:bad", "obj_type": "sheet", "type_code": 3, "owner": {"id": GRACE, "name": "Grace"}}
            ]}),
        );
        w.rpc_results.insert(
            "docs.meta".into(),
            json!({
                "token": "doccn1", "obj_type": "docx", "type_code": 22, "title": "Spec",
                "url": "https://acme.feishu.cn/docx/doccn1",
                "owner": {"id": GRACE, "name": "Grace"},
                "path": [{"token": "fld_parent", "name": "Parent"}, {"token": "doccn1", "name": "Spec"}],
                "wiki": {"token": "wikcn1", "space": "sp1"}
            }),
        );
        w.rpc_results.insert(
            "docs.read".into(),
            json!({
                "token": "doccn1", "url": "https://acme.feishu.cn/docx/doccn1", "title": "Spec",
                "format": "markdown", "content": "# Hello", "omitted": [], "blocks": 1,
                "wiki": {"token": "wikcn1", "space": "sp1"}
            }),
        );
        w.rpc_results.insert("wiki.spaces".into(), json!({"spaces": [{"id": "sp1", "name": "Eng", "kind": "team", "home": "wik_home"}]}));
        w.rpc_results.insert(
            "wiki.tree".into(),
            json!({
                "space": {"id": "sp1", "name": "Eng", "kind": "team"},
                "roots": [{"token": "wikcn1", "space": "sp1", "title": "Root", "obj_type": "docx", "type_code": 22, "url": "https://acme.feishu.cn/wiki/wikcn1"}],
                "children": {"wikcn1": [{"token": "wikcn2", "space": "sp1", "title": "Child", "obj_type": "docx", "type_code": 22, "url": "https://acme.feishu.cn/wiki/wikcn2"}]},
                "path": ["wikcn1"]
            }),
        );
        w.rpc_results.insert(
            "wiki.children".into(),
            json!({"nodes": [{"token": "wikcn2", "space": "sp1", "title": "Child", "obj_type": "docx", "type_code": 22, "url": "https://acme.feishu.cn/wiki/wikcn2"}]}),
        );
        w.rpc_results.insert(
            "wiki.path".into(),
            json!({
                "space": {"id": "sp1", "name": "Eng", "kind": "team"},
                "nodes": [{"token": "wikcn1", "space": "sp1", "title": "Root", "obj_type": "docx", "type_code": 22, "url": "https://acme.feishu.cn/wiki/wikcn1"}]
            }),
        );
        w.rpc_results.insert(
            "drive.list".into(),
            json!({
                "items": [{"id": "fn1", "token": "fld1", "kind": "folder", "obj_type": "folder", "type_code": 0, "title": "Folder A", "url": "https://acme.feishu.cn/drive/folder/fld1"}],
                "path": [{"token": "fld1", "name": "Folder A"}]
            }),
        );

        let sample_task = json!({
            "guid": "t1", "summary": "Ship PR2", "completed": false,
            "app_link": "https://acme.feishu.cn/task/t1",
            "creator": GRACE, "lists": [{"guid": "tl1", "name": "Sprint"}]
        });
        w.rpc_results.insert("tasks.list".into(), json!({"items": [sample_task]}));
        w.rpc_results.insert("tasks.search".into(), json!({"items": [{"task": {"guid": "t2", "summary": "Found", "completed": false}}]}));
        w.rpc_results.insert("tasks.get".into(), sample_task.clone());
        w.rpc_results.insert("tasks.subtasks".into(), json!({"items": [sample_task]}));
        w.rpc_results.insert("tasks.activity".into(), json!({"items": [{"id": "a1", "kind": "task_create", "key": 1, "task": "t1", "operator": GRACE}]}));
        w.rpc_results.insert("tasks.comments".into(), json!({"items": [{"id": "c1", "author": GRACE, "text": "LGTM"}]}));
        w.rpc_results.insert("task_lists.list".into(), json!({"items": [{"guid": "tl1", "name": "Sprint", "owner": GRACE, "member_count": 2}]}));
        w.rpc_results.insert("task_lists.get".into(), json!({"guid": "tl1", "name": "Sprint", "sections": [{"guid": "s1", "name": "Todo", "total": 1, "tasks": [sample_task]}], "total": 1}));
        w.rpc_results.insert("task_lists.members".into(), json!({"items": [{"id": GRACE, "kind": "user", "role": "owner", "name": "Grace"}]}));
        w.rpc_results.insert("task_lists.activity".into(), json!({"items": [{"id": "la1", "kind": "task_list_add", "key": 2, "task": "t1", "operator": GRACE}]}));

        w.rpc_results.insert("meetings.history".into(), json!({"items": [{"history_id": "h1", "meeting_id": "99", "topic": "Weekly", "kind": "meeting", "status": "ended"}]}));
        w.rpc_results.insert("meetings.ongoing".into(), json!({"items": [{"history_id": "h2", "meeting_id": "101", "topic": "Live", "kind": "meeting", "status": "ongoing", "participants": [], "complete": true}]}));
        w.rpc_results.insert("meetings.missed_calls".into(), json!({"total": 1, "confirmed": 0}));
        w.rpc_results.insert(
            "meetings.get".into(),
            json!({
                "history_id": "h1", "meeting_id": "99", "topic": "Weekly", "kind": "meeting", "status": "ended",
                "host": {"id": GRACE, "kind": "person", "name": "Grace"},
                "participants": [],
                "recordings": [{"kind": "minutes", "url": "https://acme.feishu.cn/minutes/ob123", "token": "ob123", "status": "ready", "title": "Weekly Rec"}],
                "notes": [{"url": "https://acme.feishu.cn/docx/doccn1", "token": "doccn1", "title": "Notes", "object_type": "docx"}],
                "complete": true
            }),
        );
        w.rpc_results.insert("meetings.ai_summary".into(), json!({"meeting_id": "99", "available": true, "key_points": "Points"}));
        w.rpc_results.insert("minutes.list".into(), json!({"items": [{"token": "ob123", "topic": "Weekly Rec", "url": "https://acme.feishu.cn/minutes/ob123"}]}));
        w.rpc_results.insert("minutes.search".into(), json!({"items": [{"token": "ob123", "topic": "Weekly Rec", "url": "https://acme.feishu.cn/minutes/ob123"}]}));
        w.rpc_results.insert("minutes.get".into(), json!({"token": "ob123", "url": "https://acme.feishu.cn/minutes/ob123", "topic": "Weekly Rec", "complete": true}));
        w.rpc_results.insert("minutes.transcript".into(), json!({"token": "ob123", "url": "https://acme.feishu.cn/minutes/ob123", "lang": "en", "paragraphs": [], "speakers": [{"id": GRACE, "kind": "person", "name": "Grace"}], "total": 0}));

        w.rpc_results.insert("approval.counts".into(), json!({"todo": 1}));
        w.rpc_results.insert("approval.types".into(), json!({"tab": "todo", "types": [{"name": "Leave", "keys": ["feishu:1"], "count": 1}]}));
        w.rpc_results.insert(
            "approval.list".into(),
            json!({"items": [
                {"task": "8001", "instance": "9001", "native": true, "title": "Leave", "fields": [], "status": "running", "initiator": {"user": GRACE, "name": "Grace"}, "lark_url": "https://applink.feishu.cn/client/mini_program/open?id=1"},
                {"task": "8002", "instance": "9002", "native": false, "title": "External OA", "fields": [], "status": "running"}
            ]}),
        );
        w.rpc_results.insert("approval.get".into(), json!({"instance": "9001", "task": "8001", "title": "Leave", "status": "approved", "initiator": {"user": GRACE, "name": "Grace"}}));

        w.rpc_results.insert("mail.labels".into(), json!({"labels": [{"id": "INBOX", "kind": "system", "name": "Inbox", "is_system": true, "unread": 1}]}));
        w.rpc_results.insert("mail.threads".into(), json!({"threads": [{"thread_id": "th_1", "message_id": "msg_1", "subject": "Hello", "message_count": 1}], "has_more": false}));
        w.rpc_results.insert("mail.thread".into(), json!({"thread_id": "th_1", "subject": "Hello", "messages": [{"message_id": "msg_1", "subject": "Hello", "body": "World"}]}));
        w.rpc_results.insert("mail.message".into(), json!({"message_id": "msg_1", "thread_id": "th_1", "subject": "Hello", "body": "World"}));

        w.rpc_results.insert("okr.people".into(), json!({"self": {"id": "okr_100", "lark_user": common::ME, "name": "Ada"}, "peers": [{"id": "okr_9", "lark_user": GRACE, "name": "Grace"}]}));
        w.rpc_results.insert("okr.periods".into(), json!({"owner": "okr_100", "periods": [{"okr": "okr_p1", "period": "p1", "name": "Q4"}]}));
        w.rpc_results.insert(
            "okr.get".into(),
            json!({
                "okr": "okr_p1", "period": "p1", "period_name": "Q4", "owner_id": "okr_100",
                "official_url": "https://acme.feishu.cn/okr/user/okr_100/?okrId=okr_p1",
                "objectives": [{"id": "obj_1", "text": "O1", "weight": 100.0, "score": 0.8, "progress": {"percent": 80.0, "status": "normal"}, "progress_records": 1, "key_results": [{"id": "kr_1", "text": "KR1", "weight": 50.0, "score": 0.9, "progress": {"percent": 90.0, "status": "normal"}, "progress_records": 1}]}]
            }),
        );
        w.rpc_results.insert("okr.progress".into(), json!({"target": "objective", "id": "obj_1", "records": []}));
        w.rpc_results.insert("okr.resolve".into(), json!({"user": GRACE, "owner": "okr_9"}));

        w.rpc_results.insert("people.search".into(), json!({"items": [{"user": {"id": GRACE, "name": "Grace"}}]}));
        w.rpc_results.insert("org.root".into(), json!({"departments": [{"id": "dept_1", "name": "Eng", "leader": common::ME}], "visibility": {"subordinate": true, "internal_collaboration": true, "external_collaboration": true}}));
        w.rpc_results.insert("org.department".into(), json!({"state": "ok", "department": {"id": "dept_1", "name": "Eng"}, "members": [{"id": GRACE, "name": "Grace"}], "sub_departments": [{"id": "dept_2", "name": "Infra"}]}));
        w.rpc_results.insert("org.report_line".into(), json!({"state": "ok", "chain": [{"person": {"id": common::ME, "name": "Ada"}}]}));
        w.rpc_results.insert("org.reports".into(), json!({"state": "ok", "items": [{"person": {"id": GRACE, "name": "Grace"}, "kind": "direct"}], "counts": {"direct": 1, "dotted": 0, "second_direct": 0}, "total": 1}));
        w.rpc_results.insert("org.user_groups".into(), json!({"groups": [{"id": "ug_1", "name": "Core"}]}));
        w.rpc_results.insert("org.user_group_members".into(), json!({"members": [{"id": GRACE, "name": "Grace"}]}));
        w.rpc_results.insert("teams.list".into(), json!({"teams": [{"id": "tm_1", "name": "Platform", "role": "member", "owner": common::ME}]}));
        w.rpc_results.insert("teams.get".into(), json!({"team": {"id": "tm_1", "name": "Platform", "role": "member"}, "chats": []}));
        w.rpc_results.insert("teams.members".into(), json!({"members": [{"kind": "user", "user": {"id": GRACE, "name": "Grace"}}]}));
        w.rpc_results.insert("teams.people".into(), json!({"people": [{"user": {"id": GRACE, "name": "Grace"}}], "departments_visible": true}));
    })
    .await;

    let mut hub = rig.hub().await;
    let ext_ids = |res: &Value| -> Vec<String> {
        res["references"]
            .as_array()
            .map(|a| a.iter().filter_map(|r| r["external_id"].as_str().map(str::to_string)).collect())
            .unwrap_or_default()
    };

    // 1. search
    let sm =
        hub.call("connector.call", json!({"name": "search_messages", "arguments": {"query": "ship"}})).await.unwrap();
    assert!(ext_ids(&sm).contains(&format!("person:{GRACE}")));
    hub.call("connector.call", json!({"name": "search_mentions", "arguments": {"limit": 5}})).await.unwrap();
    let sc =
        hub.call("connector.call", json!({"name": "search_chats", "arguments": {"query": "Design"}})).await.unwrap();
    assert!(sc.get("references").is_none());
    let sd = hub.call("connector.call", json!({"name": "search_docs", "arguments": {"query": "Spec"}})).await.unwrap();
    assert_eq!(
        ext_ids(&sd),
        vec![
            "doc:url:https://acme.feishu.cn/docx/doccn1".to_string(),
            "drive_folder:fld1".to_string(),
            "wiki_space:sp1".to_string(),
            format!("person:{GRACE}"),
        ]
    );

    // 2. docs
    let recent = hub.call("connector.call", json!({"name": "docs_recent", "arguments": {}})).await.unwrap();
    assert!(ext_ids(&recent).contains(&"doc:kt:sheets:shtcn1".to_string()));
    let meta = hub
        .call(
            "connector.call",
            json!({"name": "docs_meta", "arguments": {"url": "https://acme.feishu.cn/docx/doccn1"}}),
        )
        .await
        .unwrap();
    let meta_refs = ext_ids(&meta);
    assert!(meta_refs.contains(&"wiki_node:sp1:wikcn1".to_string()));
    assert!(meta_refs.contains(&"drive_folder:fld_parent".to_string()));
    assert!(!meta_refs.contains(&"drive_folder:doccn1".to_string()));

    hub.call("connector.call", json!({"name": "docs_meta", "arguments": {"reference": "wiki_node:sp1:wikcn1"}}))
        .await
        .unwrap();
    assert_eq!(rig.fake().w().called("docs.meta").last().unwrap(), &json!({"kind": "wiki", "token": "wikcn1"}));

    let read = hub
        .call("connector.call", json!({"name": "docs_read", "arguments": {"reference": "doc:url:https://acme.feishu.cn/docx/doccn1", "format": "markdown"}}))
        .await
        .unwrap();
    assert_eq!(read["content"], "# Hello");

    rig.fake().w().fail.insert("docs.read".into(), ("forbidden".into(), None));
    let forbid = hub
        .call("connector.call", json!({"name": "docs_read", "arguments": {"reference": "doc:kt:docx:doccn1"}}))
        .await
        .unwrap_err();
    assert_eq!(reason(&forbid), "forbidden");
    rig.fake().w().fail.remove("docs.read");

    let spaces =
        hub.call("connector.call", json!({"name": "wiki_spaces", "arguments": {"scope": "all"}})).await.unwrap();
    assert!(ext_ids(&spaces).contains(&"wiki_space:sp1".to_string()));
    assert!(ext_ids(&spaces).contains(&"wiki_node:sp1:wik_home".to_string()));
    hub.call("connector.call", json!({"name": "wiki_tree", "arguments": {"reference": "wiki_space:sp1"}}))
        .await
        .unwrap();
    assert_eq!(rig.fake().w().called("wiki.tree").last().unwrap(), &json!({"space": "sp1"}));
    hub.call("connector.call", json!({"name": "wiki_tree", "arguments": {"reference": "wiki_node:sp1:wikcn1"}}))
        .await
        .unwrap();
    assert_eq!(rig.fake().w().called("wiki.tree").last().unwrap(), &json!({"space": "sp1", "token": "wikcn1"}));
    hub.call("connector.call", json!({"name": "wiki_children", "arguments": {"reference": "wiki_node:sp1:wikcn1"}}))
        .await
        .unwrap();
    hub.call(
        "connector.call",
        json!({"name": "wiki_path", "arguments": {"reference": "doc:url:https://acme.feishu.cn/wiki/wikcn1"}}),
    )
    .await
    .unwrap();
    assert_eq!(rig.fake().w().called("wiki.path").last().unwrap(), &json!({"token": "wikcn1"}));
    hub.call("connector.call", json!({"name": "drive_list", "arguments": {"folder": "drive_folder:fld1"}}))
        .await
        .unwrap();
    assert_eq!(rig.fake().w().called("drive.list").last().unwrap(), &json!({"folder": "fld1"}));

    // 3. tasks
    let tl = hub.call("connector.call", json!({"name": "tasks_list", "arguments": {"status": "open"}})).await.unwrap();
    assert!(ext_ids(&tl).contains(&"task:t1".to_string()));
    assert!(ext_ids(&tl).contains(&"task_list:tl1".to_string()));
    hub.call("connector.call", json!({"name": "tasks_search", "arguments": {"query": "Found"}})).await.unwrap();
    for op in ["tasks_get", "tasks_subtasks", "tasks_activity", "tasks_comments"] {
        hub.call("connector.call", json!({"name": op, "arguments": {"reference": "task:t1"}})).await.unwrap();
    }
    let tll = hub.call("connector.call", json!({"name": "task_lists_list", "arguments": {}})).await.unwrap();
    assert!(ext_ids(&tll).contains(&"task_list:tl1".to_string()));
    for op in ["task_lists_get", "task_lists_members", "task_lists_activity"] {
        hub.call("connector.call", json!({"name": op, "arguments": {"reference": "task_list:tl1"}})).await.unwrap();
    }

    // 4. meetings
    let mh = hub.call("connector.call", json!({"name": "meetings_history", "arguments": {"limit": 10}})).await.unwrap();
    assert!(ext_ids(&mh).contains(&"meeting:h1".to_string()));
    hub.call("connector.call", json!({"name": "meetings_ongoing", "arguments": {}})).await.unwrap();
    hub.call("connector.call", json!({"name": "meetings_missed_calls", "arguments": {}})).await.unwrap();
    let mg = hub
        .call("connector.call", json!({"name": "meetings_get", "arguments": {"reference": "meeting:h1"}}))
        .await
        .unwrap();
    assert!(ext_ids(&mg).contains(&"minutes:ob123".to_string()));
    hub.call("connector.call", json!({"name": "meetings_ai_summary", "arguments": {"reference": "meeting:h1"}}))
        .await
        .unwrap();
    assert_eq!(rig.fake().w().called("meetings.ai_summary").last().unwrap(), &json!({"history_id": "h1"}));
    hub.call("connector.call", json!({"name": "meetings_ai_summary", "arguments": {"reference": "meeting_id:99"}}))
        .await
        .unwrap();
    assert_eq!(rig.fake().w().called("meetings.ai_summary").last().unwrap(), &json!({"meeting_id": "99"}));
    hub.call("connector.call", json!({"name": "minutes_list", "arguments": {}})).await.unwrap();
    hub.call("connector.call", json!({"name": "minutes_search", "arguments": {"query": "Weekly"}})).await.unwrap();
    hub.call("connector.call", json!({"name": "minutes_get", "arguments": {"reference": "minutes:ob123"}}))
        .await
        .unwrap();
    hub.call(
        "connector.call",
        json!({"name": "minutes_transcript", "arguments": {"reference": "minutes:ob123", "lang": "en"}}),
    )
    .await
    .unwrap();

    // 5. approval
    hub.call("connector.call", json!({"name": "approval_counts", "arguments": {}})).await.unwrap();
    hub.call("connector.call", json!({"name": "approval_types", "arguments": {"tab": "todo"}})).await.unwrap();
    let ap_list =
        hub.call("connector.call", json!({"name": "approval_list", "arguments": {"tab": "todo"}})).await.unwrap();
    let ap_refs = ext_ids(&ap_list);
    assert!(ap_refs.contains(&"approval:9001:8001".to_string()));
    assert!(!ap_refs.iter().any(|r| r.contains("9002")), "non-native approval must not emit approval ref");
    hub.call(
        "connector.call",
        json!({"name": "approval_get", "arguments": {"reference": "approval:9001:8001", "locale": "en-US"}}),
    )
    .await
    .unwrap();
    assert_eq!(
        rig.fake().w().called("approval.get").last().unwrap(),
        &json!({"instance": "9001", "task": "8001", "locale": "en-US"})
    );

    // 6. mail
    hub.call("connector.call", json!({"name": "mail_labels", "arguments": {}})).await.unwrap();
    let mth =
        hub.call("connector.call", json!({"name": "mail_threads", "arguments": {"label": "INBOX"}})).await.unwrap();
    assert!(ext_ids(&mth).contains(&"mail_thread:th_1".to_string()));
    assert!(ext_ids(&mth).contains(&"mail_message:msg_1".to_string()));
    hub.call("connector.call", json!({"name": "mail_thread", "arguments": {"reference": "mail_thread:th_1"}}))
        .await
        .unwrap();
    hub.call("connector.call", json!({"name": "mail_message", "arguments": {"reference": "mail_message:msg_1"}}))
        .await
        .unwrap();

    // 7. okr
    let okr_p = hub.call("connector.call", json!({"name": "okr_people", "arguments": {}})).await.unwrap();
    assert!(ext_ids(&okr_p).contains(&"okr_owner:okr_100".to_string()));
    hub.call("connector.call", json!({"name": "okr_periods", "arguments": {}})).await.unwrap();
    assert_eq!(rig.fake().w().called("okr.periods").last().unwrap(), &json!({"owner": "me"}));
    let periods = hub
        .call("connector.call", json!({"name": "okr_periods", "arguments": {"owner": "okr_owner:okr_100"}}))
        .await
        .unwrap();
    assert!(ext_ids(&periods).contains(&"okr:okr_p1".to_string()));
    let okr =
        hub.call("connector.call", json!({"name": "okr_get", "arguments": {"reference": "okr:okr_p1"}})).await.unwrap();
    assert!(ext_ids(&okr).contains(&"okr_objective:obj_1".to_string()));
    assert!(ext_ids(&okr).contains(&"okr_kr:kr_1".to_string()));
    hub.call("connector.call", json!({"name": "okr_progress", "arguments": {"reference": "okr_objective:obj_1"}}))
        .await
        .unwrap();
    assert_eq!(rig.fake().w().called("okr.progress").last().unwrap(), &json!({"target": "objective", "id": "obj_1"}));
    hub.call("connector.call", json!({"name": "okr_progress", "arguments": {"reference": "okr_kr:kr_1"}}))
        .await
        .unwrap();
    assert_eq!(rig.fake().w().called("okr.progress").last().unwrap(), &json!({"target": "kr", "id": "kr_1"}));
    hub.call(
        "connector.call",
        json!({"name": "okr_resolve", "arguments": {"user": format!("person:{GRACE}"), "keywords": ["Grace"]}}),
    )
    .await
    .unwrap();

    // 8. org
    hub.call("connector.call", json!({"name": "people_search", "arguments": {"query": "Grace"}})).await.unwrap();
    hub.call("connector.call", json!({"name": "people_batch", "arguments": {"users": [common::ME, GRACE]}}))
        .await
        .unwrap();
    let pg = hub
        .call(
            "connector.call",
            json!({"name": "people_get", "arguments": {"reference": format!("person:{GRACE}"), "chat": "7"}}),
        )
        .await
        .unwrap();
    assert!(ext_ids(&pg).contains(&"department:1".to_string()));
    let root = hub.call("connector.call", json!({"name": "org_root", "arguments": {}})).await.unwrap();
    assert!(ext_ids(&root).contains(&"department:dept_1".to_string()));
    assert!(ext_ids(&root).contains(&format!("person:{}", common::ME)));
    hub.call("connector.call", json!({"name": "org_department", "arguments": {}})).await.unwrap();
    assert_eq!(rig.fake().w().called("org.department").last().unwrap(), &json!({"department": "0"}));
    hub.call("connector.call", json!({"name": "org_department", "arguments": {"reference": "department:dept_1"}}))
        .await
        .unwrap();
    assert_eq!(rig.fake().w().called("org.department").last().unwrap(), &json!({"department": "dept_1"}));
    hub.call(
        "connector.call",
        json!({"name": "org_report_line", "arguments": {"reference": format!("person:{}", common::ME)}}),
    )
    .await
    .unwrap();
    hub.call(
        "connector.call",
        json!({"name": "org_reports", "arguments": {"reference": format!("person:{}", common::ME)}}),
    )
    .await
    .unwrap();
    hub.call("connector.call", json!({"name": "org_user_groups", "arguments": {}})).await.unwrap();
    hub.call(
        "connector.call",
        json!({"name": "org_user_group_members", "arguments": {"reference": "user_group:ug_1"}}),
    )
    .await
    .unwrap();
    hub.call("connector.call", json!({"name": "teams_list", "arguments": {}})).await.unwrap();
    hub.call("connector.call", json!({"name": "teams_get", "arguments": {"reference": "team:tm_1"}})).await.unwrap();
    hub.call("connector.call", json!({"name": "teams_members", "arguments": {"reference": "team:tm_1"}}))
        .await
        .unwrap();
    hub.call("connector.call", json!({"name": "teams_people", "arguments": {"reference": "team:tm_1"}})).await.unwrap();
}

#[tokio::test]
async fn connector_call_rejects_invalid_arguments_and_cross_type_references() {
    let rig = Rig::start_connector(enable_all_domains).await;
    let mut hub = rig.hub().await;
    let before = rig.fake().w().calls.len();

    let unknown_op = hub.call("connector.call", json!({"name": "messages_send", "arguments": {}})).await.unwrap_err();
    assert_eq!(reason(&unknown_op), "unsupported");

    for (name, arguments) in [
        ("search_chats", json!({"query": "Design", "unexpected": true})),
        ("docs_meta", json!({})),
        ("docs_meta", json!({"url": "https://acme.feishu.cn/docx/1", "kind": "docx", "token": "t"})),
        ("docs_read", json!({"reference": "task:t1"})),
        ("wiki_children", json!({"reference": "wiki_space:sp1"})),
        ("wiki_path", json!({"reference": "doc:kt:docx:doccn1"})),
        ("drive_list", json!({"folder": "doc:kt:docx:doccn1"})),
        ("tasks_get", json!({"reference": "task_list:tl1"})),
        ("approval_get", json!({"reference": "approval:9001", "file_urls": true})),
        ("okr_progress", json!({"reference": "okr_owner:okr_1"})),
        ("teams_get", json!({"reference": "person:9"})),
        ("people_batch", json!({"users": []})),
        ("people_batch", json!({"users": vec!["1"; 201]})),
    ] {
        let err = hub.call("connector.call", json!({"name": name, "arguments": arguments})).await.unwrap_err();
        assert_eq!(reason(&err), "invalid", "{name} {arguments} should fail validation before gateway call");
    }

    assert_eq!(rig.fake().w().calls.len(), before, "rejected calls must not reach gateway");
}
