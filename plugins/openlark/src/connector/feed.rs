//! Connector event feed: streams `calendar` changes from `openlark-gateway` as `ext_ws`
//! Connector v2 `type: "event"` items without IM backfill.

use std::sync::{Arc, Mutex};

use serde_json::{Value, json};
use tokio::sync::mpsc;

use crate::bridge::Bridge;
use crate::connector::calendar;
use crate::ext::proto::{MAX_BATCH_ITEMS, Reason, Rpc, RpcError, notification, now_ms};
use crate::feed::{Batch, Event, Feed, From, Started};
use crate::gateway::client::{self, GwConn, GwError};
use crate::gateway::link::LinkState;
use crate::gateway::wire::{Change, Subscribed};
use crate::map::sha256_hex;

/// Gateway journal kind subscribed by the connector feed in PR #1.
const KINDS: [&str; 1] = ["calendar"];
const CALENDAR_EVENTS: [&str; 5] =
    ["calendar.event.upsert", "calendar.event.delete", "calendar.event.rsvp", "calendar.sync", "calendar.reminder"];
const GAP_MARGIN_MS: i64 = 120_000;
/// Earliest `occurred_ms` accepted by Hub `ext_ws` (`2000-01-01`).
const MIN_TIME_MS: i64 = 946_684_800_000;
/// Maximum lead over the local clock accepted without risking `MAX_AHEAD_MS` rejection.
const MAX_EVENT_AHEAD_MS: i64 = 60_000;

/// Connector manifest event names supported for `st`.
pub fn declared_events(st: &LinkState) -> Vec<&'static str> {
    if calendar::available(st) && st.has_feature("changes.v1") { CALENDAR_EVENTS.to_vec() } else { Vec::new() }
}

/// Opens a connector event subscription on `bridge`.
///
/// When `changes.v1` or `calendar.read` is absent at the gateway, returns a live idle feed for
/// `from: "now"` so Hub keeping `changes` subscribed does not churn on missing optional scopes.
pub async fn open(bridge: &Arc<Bridge>, from: From, subscription: String) -> Rpc<(Feed, Started)> {
    let me = bridge.identity()?;
    let st = bridge.link.state();
    let tag = sha256_hex(&[&me.tenant_id, &me.user.id])[..16].to_string();
    let resume = match &from {
        From::Now => None,
        From::Cursor(c) => Some(parse_cursor(c, &tag)?),
    };

    if !calendar::available(&st) || !st.has_feature("changes.v1") {
        if resume.is_some() {
            return Err(RpcError::new(
                Reason::UnknownCursor,
                "calendar event stream is not offered on this connection",
            ));
        }
        let watermark_ms = now_ms();
        let (tx, events) = mpsc::channel(1);
        let mut stop = bridge.stop.clone();
        let task = tokio::spawn(async move {
            tokio::select! {
                () = tx.closed() => {}
                _ = stop.wait_for(|&v| v) => {}
            }
        });
        return Ok((Feed::new(events, None, task), Started { watermark_ms, resumed: false, after: 0 }));
    }

    let settings = &bridge.settings;
    let (changes_tx, changes) = mpsc::channel(4);
    let conn =
        match client::connect(&settings.gateway, &settings.gateway_token, &settings.timing, Some(changes_tx)).await {
            Ok(conn) => conn,
            Err(e) => return Err(bridge.gw_err(e).await),
        };
    let watermark_ms = now_ms();
    let params = match resume {
        None => json!({"from_head": true, "kinds": KINDS}),
        Some((seq, _)) => json!({"after": seq, "kinds": KINDS}),
    };
    let sub: Subscribed = match conn.call("changes.subscribe", params).await {
        Ok(sub) => sub,
        Err(GwError::Rpc { code, .. }) if resume.is_some() && code == "invalid" => {
            return Err(RpcError::new(Reason::UnknownCursor, "the gateway does not know that position"));
        }
        Err(e) => return Err(bridge.gw_err(e).await),
    };
    if let Some((seq, _)) = resume
        && is_pruned(seq, &sub)
    {
        return Err(RpcError::new(Reason::CursorTooOld, "the gateway no longer keeps the changes after that cursor"));
    }
    let after = resume.map_or(sub.after, |(seq, _)| seq);
    let conn = Arc::new(Mutex::new(Arc::new(conn)));
    let (events_tx, events) = mpsc::channel(1);
    let pump = Pump {
        bridge: bridge.clone(),
        conv: Converter {
            tag,
            subscription,
            last_seq: after,
            whole_at_ms: resume.map_or(watermark_ms, |(_, at_ms)| at_ms.min(watermark_ms)),
            watermark_ms: resume.is_none().then_some(watermark_ms),
        },
        conn: conn.clone(),
    };
    let task = tokio::spawn(pump.run(changes, events_tx));
    Ok((Feed::new(events, Some(conn), task), Started { watermark_ms, resumed: resume.is_some(), after }))
}

fn is_pruned(after: u64, sub: &Subscribed) -> bool {
    let first_kept = if sub.earliest == 0 { sub.head + 1 } else { sub.earliest };
    after < sub.head && after + 1 < first_kept
}

pub fn format_cursor(tag: &str, seq: u64, at_ms: i64) -> String {
    format!("c1:{tag}:{seq}:{at_ms}")
}

pub fn parse_cursor(raw: &str, expected_tag: &str) -> Rpc<(u64, i64)> {
    let bad = || RpcError::new(Reason::UnknownCursor, "the cursor belongs to another account or format");
    let rest = raw.strip_prefix("c1:").ok_or_else(bad)?;
    let mut parts = rest.splitn(3, ':');
    let _tag = parts.next().filter(|s| *s == expected_tag).ok_or_else(bad)?;
    let seq: u64 = parts.next().and_then(|s| s.parse().ok()).ok_or_else(bad)?;
    let at_ms: i64 = parts.next().and_then(|s| s.parse().ok()).filter(|&t| t >= 0).ok_or_else(bad)?;
    Ok((seq, at_ms))
}

struct Converter {
    tag: String,
    subscription: String,
    last_seq: u64,
    whole_at_ms: i64,
    watermark_ms: Option<i64>,
}

impl Converter {
    fn convert(&mut self, changes: Vec<Change>) -> Vec<Batch> {
        let mut out = Vec::new();
        let mut items = Vec::new();
        let mut moved = false;
        for ch in changes {
            if ch.seq <= self.last_seq {
                continue;
            }
            if let Some(ev) = map_change(&ch, self.whole_at_ms, self.watermark_ms) {
                if !items.is_empty() && items.len() >= MAX_BATCH_ITEMS {
                    let cursor_at = self.whole_at_ms.max(now_ms());
                    out.push(self.finish_batch(std::mem::take(&mut items), self.last_seq, cursor_at));
                }
                items.push(ev);
            }
            self.last_seq = ch.seq;
            moved = true;
        }
        // A batch whose changes were all filtered out still advances `seq` and cursor.
        if moved {
            self.whole_at_ms = self.whole_at_ms.max(now_ms());
            out.push(self.finish_batch(items, self.last_seq, self.whole_at_ms));
        }
        out
    }

    fn finish_batch(&self, items: Vec<Value>, seq: u64, cursor_at_ms: i64) -> Batch {
        let cursor = format_cursor(&self.tag, seq, cursor_at_ms);
        let frame = notification(
            "changes.batch",
            json!({
                "subscription": self.subscription,
                "seq": seq,
                "cursor": cursor,
                "items": items,
            }),
        );
        Batch { seq, frame }
    }
}

struct Pump {
    bridge: Arc<Bridge>,
    conv: Converter,
    conn: Arc<Mutex<Arc<GwConn>>>,
}

impl Pump {
    async fn run(mut self, mut changes: mpsc::Receiver<Vec<Change>>, events: mpsc::Sender<Event>) {
        loop {
            let Some(chunk) = changes.recv().await else {
                match self.reconnect().await {
                    Some(next) => {
                        changes = next;
                        continue;
                    }
                    None => {
                        let _ = events.send(Event::Reset).await;
                        return;
                    }
                }
            };
            for batch in self.conv.convert(chunk) {
                if events.send(Event::Batch(batch)).await.is_err() {
                    return;
                }
            }
        }
    }

    async fn reconnect(&mut self) -> Option<mpsc::Receiver<Vec<Change>>> {
        let settings = &self.bridge.settings;
        let idle_ms = i64::try_from(settings.timing.gateway_idle.as_millis()).unwrap_or(0);
        self.conv.whole_at_ms = self.conv.whole_at_ms.max(now_ms().saturating_sub(idle_ms).max(0));
        let mut backoff = settings.timing.reconnect_min;
        let mut stop = self.bridge.stop.clone();
        loop {
            if *stop.borrow() {
                return None;
            }
            tokio::select! {
                () = tokio::time::sleep(backoff) => {}
                _ = stop.wait_for(|&v| v) => return None,
            }
            backoff = (backoff * 2).min(settings.timing.reconnect_max);
            let (changes_tx, changes) = mpsc::channel(4);
            let Ok(conn) =
                client::connect(&settings.gateway, &settings.gateway_token, &settings.timing, Some(changes_tx)).await
            else {
                continue;
            };
            match conn
                .call::<Subscribed>("changes.subscribe", json!({"after": self.conv.last_seq, "kinds": KINDS}))
                .await
            {
                Ok(_) => {
                    *self.conn.lock().unwrap_or_else(|e| e.into_inner()) = Arc::new(conn);
                    return Some(changes);
                }
                Err(GwError::Rpc { code, .. }) if code == "invalid" => return None,
                Err(_) => {}
            }
        }
    }
}

fn opaque_id_ok(s: &str) -> bool {
    !s.is_empty() && s.len() <= 256 && !s.chars().any(char::is_control) && !s.starts_with("fp:")
}

fn bounded_event_id(seq: u64, object_id: &str) -> String {
    let raw = format!("gw:{seq}:{object_id}");
    if opaque_id_ok(&raw) { raw } else { format!("gw:{seq}:h{}", &sha256_hex(&[object_id])[..32]) }
}

fn map_change(ch: &Change, whole_at_ms: i64, watermark_ms: Option<i64>) -> Option<Value> {
    let now = now_ms();
    if ch.kind == "gap" {
        let to_ms = ch.at_ms.filter(|&at| (MIN_TIME_MS..=now + MAX_EVENT_AHEAD_MS).contains(&at)).unwrap_or(now).max(0);
        let from_ms = whole_at_ms.saturating_sub(GAP_MARGIN_MS).clamp(0, to_ms);
        return Some(json!({"type": "gap", "chats": [], "from_ms": from_ms, "to_ms": to_ms}));
    }
    if ch.kind != "calendar" {
        return None;
    }
    let object_id = ch.object_id.as_deref().unwrap_or("");
    let op = ch.op.as_deref().unwrap_or("upsert");
    let mut is_reminder = false;
    let (event_type, summary, conversation_id, topic_id) = if let Some(ev_id) = object_id.strip_prefix("event/") {
        let (et, sum) = match op {
            "delete" => ("calendar.event.delete", "Calendar event deleted or cancelled"),
            "update" => ("calendar.event.rsvp", "Calendar event RSVP updated"),
            _ => ("calendar.event.upsert", "Calendar event updated"),
        };
        (et, sum, None, Some(ev_id))
    } else if let Some(cal_id) = object_id.strip_prefix("calendar/") {
        ("calendar.sync", "Calendar updated", Some(cal_id), None)
    } else {
        let ev_id = object_id.strip_prefix("reminder/")?;
        is_reminder = true;
        ("calendar.reminder", "Calendar event reminder", None, Some(ev_id))
    };

    // Reminders carry the future event start time in `at_ms`, and deletes / series edits may carry
    // an older `updated` timestamp or truncated second. Keep `occurred_ms` at live `now` (>= wm)
    // so Hub does not reject future timestamps or downgrade real-time changes to `record_only`.
    let live_now = watermark_ms.filter(|&wm| wm <= now + MAX_EVENT_AHEAD_MS).map_or(now, |wm| now.max(wm));
    let min_ms = watermark_ms.map_or(MIN_TIME_MS, |wm| wm.max(MIN_TIME_MS));
    let occurred_ms = if is_reminder || op == "delete" {
        live_now
    } else {
        ch.at_ms.filter(|&at| (min_ms..=now + MAX_EVENT_AHEAD_MS).contains(&at)).unwrap_or(live_now)
    };
    let mut payload = json!({"object_id": object_id, "op": op});
    if is_reminder && let Some(start_ms) = ch.at_ms {
        payload["event_start_ms"] = start_ms.into();
    }
    let mut item = json!({
        "type": "event",
        "event_type": event_type,
        "event_id": bounded_event_id(ch.seq, object_id),
        "occurred_ms": occurred_ms,
        "summary": summary,
        "payload": payload,
    });
    if let Some(c) = conversation_id.filter(|s| opaque_id_ok(s)) {
        item["conversation_id"] = c.into();
    }
    if let Some(t) = topic_id.filter(|s| opaque_id_ok(s)) {
        item["topic_id"] = t.into();
    }
    Some(item)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_batch(b: &Batch) -> Value {
        serde_json::from_str::<Value>(&b.frame).expect("valid batch JSON")["params"].clone()
    }

    #[test]
    fn cursor_round_trips_and_rejects_other_tags_or_channel_prefix() {
        let c = format_cursor("abcdef0123456789", 42, 1_700_000_000_000);
        assert_eq!(c, "c1:abcdef0123456789:42:1700000000000");
        assert_eq!(parse_cursor(&c, "abcdef0123456789").unwrap(), (42, 1_700_000_000_000));
        assert!(parse_cursor(&c, "other").is_err());
        assert!(parse_cursor("1:abcdef0123456789:42:1700000000000", "abcdef0123456789").is_err());
        assert!(parse_cursor("g1:abcdef0123456789:42:1700000000000", "abcdef0123456789").is_err());
        assert!(parse_cursor("c1:abcdef0123456789:42:-1", "abcdef0123456789").is_err());
        assert!(parse_cursor("c1:abcdef0123456789:42:100:200", "abcdef0123456789").is_err());
    }

    #[test]
    fn calendar_changes_map_to_connector_event_items_and_clamp_bounds() {
        let now = now_ms();
        let up = Change {
            seq: 11,
            kind: "calendar".into(),
            op: Some("upsert".into()),
            object_id: Some("event/ev_7".into()),
            at_ms: Some(now - 5_000),
            ..Default::default()
        };
        let mapped = map_change(&up, now - 10_000, None).unwrap();
        assert_eq!(mapped["type"], "event");
        assert_eq!(mapped["event_type"], "calendar.event.upsert");
        assert_eq!(mapped["event_id"], "gw:11:event/ev_7");
        assert_eq!(mapped["occurred_ms"], now - 5_000);
        assert_eq!(mapped["topic_id"], "ev_7");

        let sync = Change {
            seq: 12,
            kind: "calendar".into(),
            op: Some("update".into()),
            object_id: Some("calendar/cal_1".into()),
            at_ms: Some(now - 1_000),
            ..Default::default()
        };
        let mapped_sync = map_change(&sync, now - 2_000, None).unwrap();
        assert_eq!(mapped_sync["event_type"], "calendar.sync");
        assert_eq!(mapped_sync["conversation_id"], "cal_1");

        let future_start = now + 72 * 3_600_000;
        let rem = Change {
            seq: 13,
            kind: "calendar".into(),
            op: Some("upsert".into()),
            object_id: Some(format!("reminder/{}", "x".repeat(300))),
            at_ms: Some(future_start),
            ..Default::default()
        };
        let mapped_rem = map_change(&rem, now, None).unwrap();
        assert_eq!(mapped_rem["event_type"], "calendar.reminder");
        assert!(mapped_rem["occurred_ms"].as_i64().unwrap() <= now + MAX_EVENT_AHEAD_MS);
        assert_eq!(mapped_rem["payload"]["event_start_ms"], future_start);
        assert!(mapped_rem["event_id"].as_str().unwrap().len() <= 256);
        assert!(mapped_rem.get("topic_id").is_none());

        let fp_bad = Change {
            seq: 14,
            kind: "calendar".into(),
            op: Some("delete".into()),
            object_id: Some("event/fp:forged".into()),
            at_ms: Some(1_000),
            ..Default::default()
        };
        let mapped_fp = map_change(&fp_bad, now, None).unwrap();
        assert!(mapped_fp["occurred_ms"].as_i64().unwrap() >= MIN_TIME_MS);
        assert!(mapped_fp.get("topic_id").is_none());
    }

    #[test]
    fn old_at_ms_delete_and_series_edits_keep_live_occurred_ms_and_are_not_dropped() {
        let now = now_ms();
        let wm = now + 50;
        let mut conv = Converter {
            tag: "accttag012345678".into(),
            subscription: "s1".into(),
            last_seq: 10,
            whole_at_ms: wm,
            watermark_ms: Some(wm),
        };
        let batches = conv.convert(vec![
            Change {
                seq: 11,
                kind: "calendar".into(),
                op: Some("delete".into()),
                object_id: Some("event/ev_old".into()),
                at_ms: Some(wm - 3_600_000),
                ..Default::default()
            },
            Change {
                seq: 12,
                kind: "calendar".into(),
                op: Some("upsert".into()),
                object_id: Some("event/ev_series".into()),
                at_ms: Some(wm - 500),
                ..Default::default()
            },
        ]);
        assert_eq!(batches.len(), 1);
        let params = parse_batch(&batches[0]);
        let items = params["items"].as_array().unwrap();
        assert_eq!(items.len(), 2);
        assert_eq!(items[0]["event_type"], "calendar.event.delete");
        assert_eq!(items[0]["topic_id"], "ev_old");
        assert!(items[0]["occurred_ms"].as_i64().unwrap() >= wm);
        assert_eq!(items[1]["event_type"], "calendar.event.upsert");
        assert_eq!(items[1]["topic_id"], "ev_series");
        assert!(items[1]["occurred_ms"].as_i64().unwrap() >= wm);

        // Even after resuming (watermark_ms = None), deletes with stale `updated * 1000` must not trigger record_only.
        let resumed_del = map_change(
            &Change {
                seq: 13,
                kind: "calendar".into(),
                op: Some("delete".into()),
                object_id: Some("event/ev_resumed_old".into()),
                at_ms: Some(now - 3_600_000),
                ..Default::default()
            },
            now,
            None,
        )
        .unwrap();
        assert!(resumed_del["occurred_ms"].as_i64().unwrap() >= now - 1_000);
    }

    #[test]
    fn filtered_only_batch_still_advances_seq_and_cursor() {
        let now = now_ms();
        let mut conv = Converter {
            tag: "accttag012345678".into(),
            subscription: "s1".into(),
            last_seq: 10,
            whole_at_ms: now - 5_000,
            watermark_ms: Some(now),
        };
        let batches = conv.convert(vec![
            Change {
                seq: 11,
                kind: "calendar".into(),
                op: Some("upsert".into()),
                object_id: Some("unknown/1".into()),
                at_ms: Some(now),
                ..Default::default()
            },
            Change {
                seq: 12,
                kind: "message".into(),
                op: Some("upsert".into()),
                object_id: Some("event/ignored".into()),
                at_ms: Some(now),
                ..Default::default()
            },
        ]);
        assert_eq!(batches.len(), 1);
        assert_eq!(conv.last_seq, 12);
        let params = parse_batch(&batches[0]);
        assert_eq!(params["seq"], 12);
        assert_eq!(params["items"], json!([]));
        let (seq, at_ms) = parse_cursor(params["cursor"].as_str().unwrap(), "accttag012345678").unwrap();
        assert_eq!(seq, 12);
        assert!(at_ms >= now);
    }

    #[test]
    fn future_reminder_does_not_pollute_whole_at_ms_and_gap_clamps_non_negative() {
        let now = now_ms();
        let future_start = now + 72 * 3_600_000;
        let mut conv = Converter {
            tag: "accttag012345678".into(),
            subscription: "s1".into(),
            last_seq: 10,
            whole_at_ms: now - 5_000,
            watermark_ms: Some(now),
        };
        let rem_batches = conv.convert(vec![Change {
            seq: 11,
            kind: "calendar".into(),
            op: Some("upsert".into()),
            object_id: Some("reminder/ev_fut".into()),
            at_ms: Some(future_start),
            ..Default::default()
        }]);
        assert_eq!(rem_batches.len(), 1);
        assert!(conv.whole_at_ms <= now_ms() + 5_000);
        let rem_params = parse_batch(&rem_batches[0]);
        let (_, cursor_at) = parse_cursor(rem_params["cursor"].as_str().unwrap(), "accttag012345678").unwrap();
        assert!(cursor_at <= now_ms() + 5_000);

        let gap_batches = conv.convert(vec![Change { seq: 12, kind: "gap".into(), ..Default::default() }]);
        assert_eq!(gap_batches.len(), 1);
        let gap = &parse_batch(&gap_batches[0])["items"][0];
        let from_ms = gap["from_ms"].as_i64().unwrap();
        let to_ms = gap["to_ms"].as_i64().unwrap();
        assert!(from_ms >= 0 && from_ms < to_ms, "gap must not collapse to zero width: {gap}");
        assert!(to_ms - from_ms >= GAP_MARGIN_MS);

        let low_gap = map_change(&Change { seq: 13, kind: "gap".into(), ..Default::default() }, 50_000, None).unwrap();
        assert_eq!(low_gap["from_ms"], 0);
        assert!(low_gap["to_ms"].as_i64().unwrap() > 0);
    }

    #[test]
    fn converts_more_than_max_batch_items_with_strictly_increasing_seqs() {
        let now = now_ms();
        let mut conv = Converter {
            tag: "accttag012345678".into(),
            subscription: "s1".into(),
            last_seq: 0,
            whole_at_ms: now,
            watermark_ms: Some(now),
        };
        let changes: Vec<Change> = (1..=u64::try_from(MAX_BATCH_ITEMS + 1).unwrap())
            .map(|seq| Change {
                seq,
                kind: "calendar".into(),
                op: Some("upsert".into()),
                object_id: Some(format!("event/ev_{seq}")),
                at_ms: Some(now),
                ..Default::default()
            })
            .collect();
        let batches = conv.convert(changes);
        assert_eq!(batches.len(), 2);
        assert_eq!(batches[0].seq, MAX_BATCH_ITEMS as u64);
        assert_eq!(batches[1].seq, (MAX_BATCH_ITEMS + 1) as u64);
        assert_eq!(parse_batch(&batches[0])["items"].as_array().unwrap().len(), MAX_BATCH_ITEMS);
        assert_eq!(parse_batch(&batches[1])["items"].as_array().unwrap().len(), 1);
    }
}
