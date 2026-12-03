//! `calendar.v1` Profile implementation backed by `openlark-gateway`'s `calendar.*` RPCs.

use std::collections::HashSet;

use serde::Deserialize;
use serde_json::{Value, json};
use steve_channel_api::{
    CapabilityGapReason, CapabilityKey, ChannelError, ChannelErrorCode, ErrorScope, RetryDirective,
};

use crate::driver::OpenLarkDriver;
use crate::gateway::client::GwError;
use crate::gateway::link::{Identity, LinkState};
use crate::map;

type CalResult<T = Value> = Result<T, ChannelError>;

pub const PROFILE_ID: &str = "calendar.v1";

/// Maximum events returned by `cal.events.list`, matching Hub `steve-calendar`.
const MAX_EVENTS: usize = 5000;
/// Maximum calendars returned by `cal.calendars.list`, matching Hub `steve-calendar`.
const MAX_CALENDARS: usize = 100;
/// Gateway `calendar.events.list` enforces `<= 62` days per call; chunk in 60-day windows.
const CHUNK_MS: i64 = 60 * 86_400_000;
/// Upper guard against unbounded time ranges (10 years).
const MAX_QUERY_RANGE_MS: i64 = 3660 * 86_400_000;
const DAY_MS: i64 = 86_400_000;

/// Whether the gateway and credential can serve `calendar.v1` reads.
pub fn available(st: &LinkState) -> bool {
    st.has_feature("calendar.v1") && st.has_scope("calendar.read")
}

#[derive(Debug, Deserialize)]
struct GwCalendarsList {
    calendars: Vec<GwCalendar>,
}

#[derive(Debug, Deserialize)]
struct GwCalendar {
    id: String,
    name: String,
    #[serde(default)]
    kind: String,
    #[serde(default)]
    role: String,
    #[serde(default)]
    own: bool,
    #[serde(default)]
    shown: bool,
    #[serde(default)]
    timezone: Option<String>,
    #[serde(default)]
    color: Option<i32>,
}

#[derive(Debug, Deserialize)]
struct GwEventKey {
    #[serde(default)]
    uid: String,
    #[serde(default)]
    original_time_ms: i64,
}

#[derive(Debug, Deserialize)]
struct GwEventSummary {
    id: String,
    #[serde(default)]
    occurrence_start_ms: Option<i64>,
    key: GwEventKey,
    #[serde(default)]
    title: Option<String>,
    start_ms: i64,
    end_ms: i64,
    #[serde(default)]
    all_day: bool,
    #[serde(default)]
    timezone: Option<String>,
    #[serde(default)]
    status: String,
    #[serde(default)]
    rsvp: String,
    #[serde(default)]
    location: Option<String>,
    #[serde(default)]
    meeting_url: Option<String>,
}

#[derive(Debug, Deserialize)]
struct GwEventsList {
    events: Vec<GwEventSummary>,
    #[serde(default)]
    failed_calendars: Vec<String>,
}

#[derive(Debug, Deserialize)]
struct GwAttendee {
    #[serde(default)]
    user: Option<String>,
    #[serde(default)]
    email: Option<String>,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    status: String,
    #[serde(default)]
    organizer: bool,
    #[serde(default)]
    optional: bool,
}

#[derive(Debug, Default, Deserialize)]
struct GwVideoMeeting {
    #[serde(default)]
    url: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
struct GwAbilities {
    #[serde(default)]
    modify: bool,
}

#[derive(Debug, Deserialize)]
struct GwEvent {
    #[serde(flatten)]
    summary: GwEventSummary,
    #[serde(default)]
    description: Option<String>,
    #[serde(default)]
    organizer: Option<GwAttendee>,
    #[serde(default)]
    attendees: Vec<GwAttendee>,
    #[serde(default)]
    video_meeting: Option<GwVideoMeeting>,
    #[serde(default)]
    can: GwAbilities,
}

impl OpenLarkDriver {
    pub(crate) async fn calendar_profile(&self, method: &str, args: &Value) -> CalResult {
        let st = self.link.state();
        if !available(&st) {
            let reason = if !st.has_feature("calendar.v1") {
                CapabilityGapReason::PlatformUnsupported
            } else {
                CapabilityGapReason::MissingPermission { scope_code: "calendar.read".to_string() }
            };
            return Err(ChannelError::capability_unsupported(CapabilityKey::Signals, reason));
        }
        match method {
            "cal.calendars.list" => self.cal_calendars_list().await,
            "cal.events.list" => self.cal_events_list(args).await,
            "cal.events.get" => self.cal_events_get(args).await,
            _ => Err(ChannelError::capability_unsupported(
                CapabilityKey::Signals,
                CapabilityGapReason::PlatformUnsupported,
            )),
        }
    }

    async fn cal_calendars_list(&self) -> CalResult {
        let me = self.identity().ok();
        let res: GwCalendarsList =
            self.gw_scoped("calendar.calendars.list", json!({"fresh": false}), Some("calendar.read")).await?;
        let mut cals: Vec<GwCalendar> = res.calendars.into_iter().filter(|c| c.kind != "resource").collect();
        // Prefer the account's own calendar and shown calendars when capped at MAX_CALENDARS.
        cals.sort_by_key(|c| (!c.own, !c.shown));
        let calendars: Vec<Value> =
            cals.into_iter().take(MAX_CALENDARS).map(|c| map_calendar(c, me.as_ref())).collect();
        Ok(json!({"calendars": calendars}))
    }

    async fn cal_events_list(&self, args: &Value) -> CalResult {
        let Some(calendar) = args.get("calendar").and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty())
        else {
            return Err(ChannelError::invalid_field("calendar", "required"));
        };
        let Some(from_ms) = args.get("from_ms").and_then(Value::as_i64) else {
            return Err(ChannelError::invalid_field("from_ms", "expected_integer"));
        };
        let Some(to_ms) = args.get("to_ms").and_then(Value::as_i64) else {
            return Err(ChannelError::invalid_field("to_ms", "expected_integer"));
        };
        if to_ms < from_ms {
            return Err(ChannelError::invalid_field("to_ms", "precedes_from_ms"));
        }
        if to_ms.saturating_sub(from_ms) > MAX_QUERY_RANGE_MS {
            return Err(ChannelError::invalid_field("to_ms", "range_too_large"));
        }
        if to_ms == from_ms {
            return Ok(json!({"events": []}));
        }

        let mut seen = HashSet::new();
        let mut out = Vec::new();
        let mut cursor = from_ms;
        while cursor < to_ms && out.len() < MAX_EVENTS {
            let seg_end = cursor.saturating_add(CHUNK_MS).min(to_ms);
            let page: GwEventsList = self
                .gw_scoped(
                    "calendar.events.list",
                    json!({"start_ms": cursor, "end_ms": seg_end, "calendars": [calendar]}),
                    Some("calendar.read"),
                )
                .await?;
            if !page.failed_calendars.is_empty() {
                return Err(ChannelError::simple(
                    ChannelErrorCode::UpstreamUnavailable,
                    RetryDirective::Backoff,
                    ErrorScope::Operation,
                )
                .with_platform_raw_code("calendar_read_incomplete"));
            }
            for ev in page.events {
                let remote_id = encode_event_id(&ev.id, ev.occurrence_start_ms);
                if seen.insert(remote_id.clone()) {
                    out.push(map_event_summary(&ev, remote_id));
                    if out.len() >= MAX_EVENTS {
                        break;
                    }
                }
            }
            cursor = seg_end;
        }
        Ok(json!({"events": out}))
    }

    async fn cal_events_get(&self, args: &Value) -> CalResult {
        let Some(event_arg) = args.get("event").and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty()) else {
            return Err(ChannelError::invalid_field("event", "required"));
        };
        let (base_id, occ_ms) = decode_event_id(event_arg);
        let mut gw_params = json!({"event": base_id});
        if let Some(ms) = occ_ms {
            gw_params["occurrence_start_ms"] = ms.into();
        }
        let me = self.identity().ok();
        let raw = match self.link.call::<Value>("calendar.events.get", gw_params).await {
            Ok(v) => v,
            Err(GwError::Rpc { code, .. }) if code == "not_found" => return Ok(json!({"event": null})),
            Err(e) => return Err(self.gw_err_with(e, map::NotFoundKind::Message, Some("calendar.read")).await),
        };
        let ev: GwEvent = serde_json::from_value(raw).map_err(|_| {
            ChannelError::simple(ChannelErrorCode::InternalError, RetryDirective::Never, ErrorScope::Operation)
        })?;
        let remote_id = encode_event_id(&ev.summary.id, ev.summary.occurrence_start_ms.or(occ_ms));
        Ok(json!({"event": map_event_full(&ev, remote_id, me.as_ref())}))
    }
}

/// Encodes a series occurrence as `<id>@<occurrence_start_ms>` so `cal.events.get` can restore
/// `occurrence_start_ms` when reading back a single expanded instance.
pub fn encode_event_id(id: &str, occurrence_start_ms: Option<i64>) -> String {
    match occurrence_start_ms {
        Some(ms) => format!("{id}@{ms}"),
        None => id.to_string(),
    }
}

/// Splits `<id>@<occurrence_start_ms>` back into gateway `(event, occurrence_start_ms)`.
pub fn decode_event_id(encoded: &str) -> (&str, Option<i64>) {
    if let Some((base, suffix)) = encoded.rsplit_once('@')
        && !base.is_empty()
        && let Ok(ms) = suffix.parse::<i64>()
    {
        return (base, Some(ms));
    }
    (encoded, None)
}

fn map_calendar(cal: GwCalendar, me: Option<&Identity>) -> Value {
    let kind = if cal.own {
        "primary"
    } else if matches!(cal.kind.as_str(), "google" | "exchange" | "email" | "activity" | "phone") {
        "subscribed"
    } else {
        "shared"
    };
    let mut obj = json!({
        "id": cal.id,
        "name": cal.name,
        "kind": kind,
    });
    let is_own = cal.own || cal.role == "owner";
    if matches!(cal.role.as_str(), "free_busy" | "reader" | "writer" | "owner") {
        obj["role"] = cal.role.into();
    }
    if let Some(color) = cal.color {
        obj["color"] = format!("#{:06x}", (color as u32) & 0x00ff_ffff).into();
    }
    if let Some(tz) = cal.timezone.filter(|t| !t.is_empty()) {
        obj["tz"] = tz.into();
    }
    if is_own {
        let mut owner = json!({"self": true});
        if let Some(me) = me {
            if let Some(email) = map::primary_email(&me.user) {
                owner["email"] = email.into();
            }
            if let Some(name) = map::display(&me.user) {
                owner["name"] = name.into();
            }
            owner["ref"] = format!("lark:{}", me.user.id).into();
        }
        obj["owner"] = owner;
    } else {
        // Explicit `self: false` ensures Hub keeps colleague/shared calendars distinct from own.
        obj["owner"] = json!({
            "self": false,
            "name": cal.name,
            "ref": format!("lark-cal:{}", cal.id),
        });
    }
    obj
}

fn map_event_summary(s: &GwEventSummary, remote_id: String) -> Value {
    let end_ms = if s.all_day && s.end_ms <= s.start_ms { s.start_ms + DAY_MS } else { s.end_ms };
    let mut obj = json!({
        "id": remote_id,
        "start": map_when(s.all_day, s.start_ms, s.timezone.as_deref()),
        "end": map_when(s.all_day, end_ms, s.timezone.as_deref()),
    });
    if let Some(title) = s.title.as_deref() {
        obj["title"] = title.into();
    }
    if let Some(occ) = s.occurrence_start_ms {
        obj["series_id"] = s.id.clone().into();
        obj["original_start"] = if s.all_day { ms_to_utc_date(occ) } else { occ.to_string() }.into();
    } else if s.key.original_time_ms != 0 {
        obj["original_start"] =
            if s.all_day { ms_to_utc_date(s.key.original_time_ms) } else { s.key.original_time_ms.to_string() }.into();
    }
    if !s.key.uid.is_empty() {
        obj["ical_uid"] = s.key.uid.clone().into();
    }
    if let Some(loc) = s.location.as_deref().filter(|v| !v.is_empty()) {
        obj["location"] = loc.into();
    }
    if let Some(url) = s.meeting_url.as_deref().filter(|v| !v.is_empty()) {
        obj["meeting_url"] = url.into();
    }
    if let Some(status) = map_status(&s.status) {
        obj["status"] = status.into();
    }
    if let Some(rsvp) = map_rsvp(&s.rsvp) {
        obj["my_rsvp"] = rsvp.into();
    }
    obj
}

fn map_event_full(ev: &GwEvent, remote_id: String, me: Option<&Identity>) -> Value {
    let mut obj = map_event_summary(&ev.summary, remote_id);
    if let Some(desc) = ev.description.as_deref().filter(|s| !s.is_empty()) {
        obj["description"] = desc.into();
    }
    if obj.get("meeting_url").is_none()
        && let Some(url) = ev.video_meeting.as_ref().and_then(|v| v.url.as_deref()).filter(|s| !s.is_empty())
    {
        obj["meeting_url"] = url.into();
    }
    if let Some(org) = &ev.organizer {
        obj["organizer"] = map_person(org, me);
    }
    if !ev.attendees.is_empty() {
        let list: Vec<Value> = ev.attendees.iter().map(|a| map_attendee(a, me)).collect();
        obj["attendees"] = list.into();
    }
    obj["can_modify"] = ev.can.modify.into();
    obj
}

fn map_person(a: &GwAttendee, me: Option<&Identity>) -> Value {
    let mut obj = json!({});
    if let Some(email) = a.email.as_deref().filter(|s| !s.is_empty()) {
        obj["email"] = email.into();
    }
    if let Some(name) = a.name.as_deref().filter(|s| !s.is_empty()) {
        obj["name"] = name.into();
    }
    if let Some(uid) = a.user.as_deref().filter(|s| !s.is_empty()) {
        obj["ref"] = format!("lark:{uid}").into();
    }
    let is_self = me.is_some_and(|m| {
        a.user.as_deref().is_some_and(|uid| !uid.is_empty() && uid == m.user.id)
            || a.email
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .is_some_and(|ae| map::emails(&m.user).iter().any(|e| ae.eq_ignore_ascii_case(e)))
    });
    if is_self {
        obj["self"] = true.into();
    }
    obj
}

fn map_attendee(a: &GwAttendee, me: Option<&Identity>) -> Value {
    let mut obj = map_person(a, me);
    if let Some(rsvp) = map_rsvp(&a.status) {
        obj["rsvp"] = rsvp.into();
    }
    if a.organizer {
        obj["organizer"] = true.into();
    }
    if a.optional {
        obj["optional"] = true.into();
    }
    obj
}

fn map_when(all_day: bool, ms: i64, tz: Option<&str>) -> Value {
    if all_day {
        let date = ms_to_utc_date(ms);
        let mut v = json!({"date": date});
        if let Some(tz) = tz.filter(|s| !s.is_empty()) {
            v["tz"] = tz.into();
        }
        v
    } else {
        let mut v = json!({"ms": ms});
        if let Some(tz) = tz.filter(|s| !s.is_empty()) {
            v["tz"] = tz.into();
        }
        v
    }
}

fn map_status(s: &str) -> Option<&'static str> {
    match s {
        "confirmed" => Some("confirmed"),
        "tentative" => Some("tentative"),
        "cancelled" => Some("cancelled"),
        _ => None,
    }
}

/// Maps gateway RSVP values (`accept`/`decline`/`tentative`/`needs_action`/`removed`) to Hub's
/// `steve-calendar` enum (`accepted`/`declined`/`tentative`/`needs_action`).
pub fn map_rsvp(s: &str) -> Option<&'static str> {
    match s {
        "accept" | "accepted" => Some("accepted"),
        "decline" | "declined" | "removed" => Some("declined"),
        "tentative" => Some("tentative"),
        "needs_action" => Some("needs_action"),
        _ => None,
    }
}

/// Converts epoch milliseconds at UTC midnight into `YYYY-MM-DD` (Howard Hinnant's civil algorithm).
pub fn ms_to_utc_date(ms: i64) -> String {
    let days = ms.div_euclid(DAY_MS);
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + i64::from(m <= 2);
    format!("{year:04}-{m:02}-{d:02}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn civil_date_handles_epoch_leap_and_month_boundaries() {
        assert_eq!(ms_to_utc_date(0), "1970-01-01");
        assert_eq!(ms_to_utc_date(1_709_164_800_000), "2024-02-29");
        assert_eq!(ms_to_utc_date(1_709_251_200_000), "2024-03-01");
        assert_eq!(ms_to_utc_date(-86_400_000), "1969-12-31");
    }

    #[test]
    fn event_id_round_trips_occurrence_timestamp() {
        let single = encode_event_id("ev_123", None);
        assert_eq!(single, "ev_123");
        assert_eq!(decode_event_id(&single), ("ev_123", None));

        let occ = encode_event_id("ev_series@abc", Some(1_700_000_000_000));
        assert_eq!(occ, "ev_series@abc@1700000000000");
        assert_eq!(decode_event_id(&occ), ("ev_series@abc", Some(1_700_000_000_000)));
    }

    #[test]
    fn rsvp_mapping_normalizes_gateway_verbs() {
        assert_eq!(map_rsvp("accept"), Some("accepted"));
        assert_eq!(map_rsvp("decline"), Some("declined"));
        assert_eq!(map_rsvp("removed"), Some("declined"));
        assert_eq!(map_rsvp("tentative"), Some("tentative"));
        assert_eq!(map_rsvp("needs_action"), Some("needs_action"));
        assert_eq!(map_rsvp("other"), None);
    }

    #[test]
    fn maps_owner_original_start_string_and_omits_null_title() {
        let own = map_calendar(
            GwCalendar {
                id: "c_own".into(),
                name: "Mine".into(),
                kind: "primary".into(),
                role: "owner".into(),
                own: true,
                shown: true,
                timezone: Some("Asia/Shanghai".into()),
                color: Some(-1_i32),
            },
            None,
        );
        assert_eq!(own["kind"], "primary");
        assert_eq!(own["owner"]["self"], true);
        assert_eq!(own["color"], "#ffffff");

        let shared = map_calendar(
            GwCalendar {
                id: "c_col".into(),
                name: "Colleague".into(),
                kind: "other".into(),
                role: "reader".into(),
                own: false,
                shown: true,
                timezone: None,
                color: None,
            },
            None,
        );
        assert_eq!(shared["kind"], "shared");
        assert_eq!(shared["owner"]["self"], false);
        assert_eq!(shared["owner"]["ref"], "lark-cal:c_col");

        let timed = map_event_summary(
            &GwEventSummary {
                id: "ev_s".into(),
                occurrence_start_ms: Some(1_700_000_000_000),
                key: GwEventKey { uid: "u1".into(), original_time_ms: 0 },
                title: None,
                start_ms: 1_700_000_000_000,
                end_ms: 1_700_003_600_000,
                all_day: false,
                timezone: None,
                status: "confirmed".into(),
                rsvp: "accept".into(),
                location: None,
                meeting_url: None,
            },
            "ev_s@1700000000000".into(),
        );
        assert!(timed.get("title").is_none());
        assert_eq!(timed["original_start"], "1700000000000");
        assert_eq!(timed["my_rsvp"], "accepted");

        let all_day = map_event_summary(
            &GwEventSummary {
                id: "ev_ad".into(),
                occurrence_start_ms: Some(1_709_164_800_000),
                key: GwEventKey { uid: "u2".into(), original_time_ms: 0 },
                title: Some("Holiday".into()),
                start_ms: 1_709_164_800_000,
                end_ms: 1_709_164_800_000,
                all_day: true,
                timezone: Some("UTC".into()),
                status: "confirmed".into(),
                rsvp: "needs_action".into(),
                location: None,
                meeting_url: None,
            },
            "ev_ad@1709164800000".into(),
        );
        assert_eq!(all_day["original_start"], "2024-02-29");
        assert_eq!(all_day["end"]["date"], "2024-03-01");
    }

    #[test]
    fn colleague_primary_calendar_maps_to_shared_and_keeps_self_false() {
        let col_prim = map_calendar(
            GwCalendar {
                id: "c_col_prim".into(),
                name: "Colleague Primary".into(),
                kind: "primary".into(),
                role: "free_busy".into(),
                own: false,
                shown: true,
                timezone: None,
                color: None,
            },
            None,
        );
        assert_eq!(col_prim["kind"], "shared");
        assert_eq!(col_prim["owner"]["self"], false);

        let subscribed = map_calendar(
            GwCalendar {
                id: "c_google".into(),
                name: "Google".into(),
                kind: "google".into(),
                role: "reader".into(),
                own: false,
                shown: true,
                timezone: None,
                color: None,
            },
            None,
        );
        assert_eq!(subscribed["kind"], "subscribed");
        assert_eq!(subscribed["owner"]["self"], false);
    }

    #[test]
    fn enterprise_email_and_en_name_fallback_for_owner_and_attendees() {
        use crate::gateway::wire::User;

        let me_enterprise_only = Identity {
            user: User {
                id: "100".into(),
                enterprise_email: Some("Ada@Corp.Example".into()),
                en_name: Some("Ada Lovelace".into()),
                ..User::default()
            },
            tenant_id: "t1".into(),
            tenant_name: None,
        };
        let cal = map_calendar(
            GwCalendar {
                id: "c_own".into(),
                name: "Primary".into(),
                kind: "primary".into(),
                role: "owner".into(),
                own: true,
                shown: true,
                timezone: None,
                color: None,
            },
            Some(&me_enterprise_only),
        );
        assert_eq!(cal["owner"]["email"], "ada@corp.example");
        assert_eq!(cal["owner"]["name"], "Ada Lovelace");

        let att_ent = map_person(
            &GwAttendee {
                user: None,
                email: Some("  ADA@CORP.EXAMPLE ".into()),
                name: Some("Ada".into()),
                status: "accept".into(),
                organizer: false,
                optional: false,
            },
            Some(&me_enterprise_only),
        );
        assert_eq!(att_ent["self"], true);

        let me_both = Identity {
            user: User {
                id: "100".into(),
                email: Some("personal@example.com".into()),
                enterprise_email: Some("ada@corp.example".into()),
                name: Some("Ada".into()),
                ..User::default()
            },
            tenant_id: "t1".into(),
            tenant_name: None,
        };
        let att_personal = map_person(
            &GwAttendee {
                user: None,
                email: Some("PERSONAL@example.com".into()),
                name: None,
                status: "accept".into(),
                organizer: false,
                optional: false,
            },
            Some(&me_both),
        );
        let att_corp = map_person(
            &GwAttendee {
                user: None,
                email: Some("ada@corp.example".into()),
                name: None,
                status: "accept".into(),
                organizer: false,
                optional: false,
            },
            Some(&me_both),
        );
        let att_other = map_person(
            &GwAttendee {
                user: None,
                email: Some("grace@corp.example".into()),
                name: None,
                status: "accept".into(),
                organizer: false,
                optional: false,
            },
            Some(&me_both),
        );
        assert_eq!(att_personal["self"], true);
        assert_eq!(att_corp["self"], true);
        assert!(att_other.get("self").is_none());
    }
}
