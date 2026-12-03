//! Non-IM coexisting profiles exposed on the unified `openlark` provider (`calendar.v1` and
//! `workspace_ops.v1`) via `channel.v2` `profile.call`.

pub mod calendar;
pub mod ops;

use serde_json::{Value, json};
use steve_channel_api::{CapabilityGapReason, CapabilityKey, ChannelError, DEFAULT_SPEC_VERSION, ProfileDecl};

use crate::driver::OpenLarkDriver;
use crate::gateway::link::LinkState;

/// Lists non-IM profile declarations advertised in `ChannelHello.profiles` for `st`.
pub fn profile_decls(st: &LinkState) -> Vec<ProfileDecl> {
    let mut out = Vec::new();
    if calendar::available(st) {
        out.push(ProfileDecl {
            id: calendar::PROFILE_ID.to_string(),
            spec_version: DEFAULT_SPEC_VERSION,
            capabilities: vec!["cal.read".to_string(), "instances".to_string(), "ical_uid".to_string()],
        });
    }
    let op_names = ops::active_op_names(st);
    if !op_names.is_empty() {
        out.push(ProfileDecl {
            id: ops::PROFILE_ID.to_string(),
            spec_version: DEFAULT_SPEC_VERSION,
            capabilities: op_names,
        });
    }
    out
}

/// Connector-style operation manifest summary returned by `workspace_ops.v1` `ops.manifest`
/// and tested against Connector v2 schema invariants.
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
        "profiles": profiles,
    })
}

impl OpenLarkDriver {
    pub(crate) async fn dispatch_profile(
        &self,
        profile: &str,
        method: &str,
        arguments: &Value,
    ) -> Result<Value, ChannelError> {
        match profile {
            calendar::PROFILE_ID => self.calendar_profile(method, arguments).await,
            ops::PROFILE_ID => self.workspace_ops_profile(method, arguments).await,
            _ => Err(ChannelError::capability_unsupported(
                CapabilityKey::Signals,
                CapabilityGapReason::PlatformUnsupported,
            )),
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
            upstream: None,
            identity: None,
            features: features.iter().map(|s| (*s).to_string()).collect(),
            scopes: scopes.iter().map(|s| (*s).to_string()).collect(),
            conn: None,
        }
    }

    #[test]
    fn profile_decls_gate_calendar_and_workspace_ops_by_feature_and_scope() {
        let cal_only = profile_decls(&link_with(&["calendar.v1"], &["calendar.read"]));
        assert_eq!(cal_only.len(), 1);
        assert_eq!(cal_only[0].id, "calendar.v1");

        let no_scope = profile_decls(&link_with(&["calendar.v1", "search.v1"], &["messages.read"]));
        assert!(no_scope.is_empty());

        let both = profile_decls(&link_with(
            &["calendar.v1", "search.v1", "org.v1"],
            &["calendar.read", "search.read", "people.read"],
        ));
        assert_eq!(both.len(), 2);
        assert_eq!(both[0].id, "calendar.v1");
        assert_eq!(both[1].id, "workspace_ops.v1");
        assert_eq!(both[1].capabilities.len(), 7);
    }
}
