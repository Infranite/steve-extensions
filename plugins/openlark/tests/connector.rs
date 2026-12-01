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
    assert_eq!(conn_hello["connector"]["operations"], json!([]));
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
    let cursor = batch["cursor"].as_str().unwrap().to_string();
    assert!(cursor.starts_with("c1:"));
    let mut items = batch["items"].as_array().unwrap().clone();
    while items.len() < 5 {
        let next = hub.batch_with_items().await;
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
