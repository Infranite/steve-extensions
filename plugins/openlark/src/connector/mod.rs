//! Steve Connector v2 surface (`kind: "connector"`): `calendar.v1` Profile and non-IM event feed.

pub mod calendar;
pub mod feed;
pub mod ops;

use serde_json::{Value, json};

use crate::bridge::Bridge;
use crate::ext::proto::{Reason, Rpc, RpcError};
use crate::gateway::link::LinkState;

/// Connector manifest v2 announced inside `hello.result.connector`.
pub fn manifest(st: &LinkState) -> Value {
    let mut profiles = Vec::new();
    if calendar::available(st) {
        profiles.push(json!({
            "id": calendar::PROFILE_ID,
            "caps": ["cal.read"],
            "features": ["instances", "ical_uid"],
        }));
    }
    json!({
        "version": 2,
        "id": "openlark",
        "operations": ops::operations(st),
        "events": feed::declared_events(st),
        "profiles": profiles,
    })
}

impl Bridge {
    /// Dispatches Steve Connector v2 `profile.call {profile, method, arguments}`.
    pub async fn profile_call(&self, params: &Value) -> Rpc {
        let Some(profile) = params.get("profile").and_then(Value::as_str).filter(|s| !s.is_empty()) else {
            return Err(RpcError::invalid("`profile` must be a non-empty string"));
        };
        let Some(method) = params.get("method").and_then(Value::as_str).filter(|s| !s.is_empty()) else {
            return Err(RpcError::invalid("`method` must be a non-empty string"));
        };
        let arguments = match params.get("arguments") {
            None | Some(Value::Null) => json!({}),
            Some(v @ Value::Object(_)) => v.clone(),
            Some(_) => return Err(RpcError::invalid("`arguments` must be an object")),
        };
        match profile {
            calendar::PROFILE_ID => self.calendar_profile(method, &arguments).await,
            _ => Err(RpcError::new(Reason::Unsupported, "this connector does not offer that profile")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::gateway::link::{LinkState, LinkStatus, Session};

    fn link_with(features: &[&str], scopes: &[&str]) -> LinkState {
        LinkState {
            status: LinkStatus::Up,
            session: Session::Ok,
            push_connected: Some(true),
            identity: None,
            features: features.iter().map(|s| (*s).to_string()).collect(),
            scopes: scopes.iter().map(|s| (*s).to_string()).collect(),
            conn: None,
        }
    }

    #[test]
    fn manifest_declares_v2_calendar_profile_only_when_supported_and_scoped() {
        let full = manifest(&link_with(&["calendar.v1", "changes.v1"], &["calendar.read"]));
        assert_eq!(full["version"], 2);
        assert_eq!(full["id"], "openlark");
        assert_eq!(full["operations"], json!([]));
        assert_eq!(
            full["profiles"],
            json!([{"id": "calendar.v1", "caps": ["cal.read"], "features": ["instances", "ical_uid"]}])
        );
        assert!(!full["events"].as_array().unwrap().is_empty());

        let no_scope = manifest(&link_with(&["calendar.v1", "changes.v1"], &["messages.read"]));
        assert_eq!(no_scope["profiles"], json!([]));
        assert_eq!(no_scope["events"], json!([]));

        let no_changes = manifest(&link_with(&["calendar.v1"], &["calendar.read"]));
        assert_eq!(no_changes["profiles"].as_array().unwrap().len(), 1);
        assert_eq!(no_changes["events"], json!([]));

        let with_ops = manifest(&link_with(
            &["calendar.v1", "changes.v1", "search.v1", "org.v1"],
            &["calendar.read", "search.read", "people.read"],
        ));
        assert_eq!(with_ops["profiles"].as_array().unwrap().len(), 1);
        assert!(!with_ops["events"].as_array().unwrap().is_empty());
        assert_eq!(with_ops["operations"].as_array().unwrap().len(), 7);
    }
}
