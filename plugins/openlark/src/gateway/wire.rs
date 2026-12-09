//! Wire serde types for the `openlark-protocol v0` gateway interface.
//!
//! Every struct and field here matches `openlark-protocol` verbatim (no invented or transitional
//! compatibility fields). Unknown future fields sent by newer gateways are ignored cleanly.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// The protocol name the gateway must answer in hello.
pub const PROTOCOL: &str = "openlark/0";

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct User {
    /// The gateway's own id of the user.
    #[serde(default)]
    pub id: String,
    /// Cross-app union id when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub union_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub open_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub email: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enterprise_email: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub en_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub external: Option<bool>,
    /// `user`, `bot`, `app`, or `system`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub avatar_url: Option<String>,
    /// Upstream static-resource key of the user's avatar (`im_avatars.v1`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub avatar_key: Option<String>,
    /// Gateway media proxy ref (`a.u.<user>.<b64url_key>`) downloadable via `GET /v0/media/{ref}`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub avatar_ref: Option<String>,
}

/// Real `openlark-protocol::hello::Tenant`: only `id` and optional `name`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Tenant {
    #[serde(default)]
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct Account {
    #[serde(default)]
    pub user: Option<User>,
    #[serde(default)]
    pub tenant: Option<Tenant>,
    /// `ok`, `expired`, or `locked`.
    #[serde(default)]
    pub session: String,
}

/// Real `openlark-protocol::push::UpstreamStatus` carried in `hello.upstream` and `upstream.status`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
pub struct GwUpstreamStatus {
    /// `ok`, `degraded`, or `down`.
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default)]
    pub since_ms: Option<i64>,
    #[serde(default)]
    pub duration_ms: Option<u64>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct HelloResult {
    #[serde(default)]
    pub protocol: String,
    #[serde(default)]
    pub account: Account,
    #[serde(default)]
    pub scopes: Vec<String>,
    #[serde(default)]
    pub features: Vec<String>,
    /// Gateway write-target policy: `self`, `allowlist`, or `open`.
    #[serde(default)]
    pub write_mode: Option<String>,
    /// Current upstream link health (Lark session + push stream).
    #[serde(default)]
    pub upstream: Option<GwUpstreamStatus>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Me {
    pub user: User,
    pub tenant: Tenant,
}

/// Real `openlark-protocol::types::Chat`.
///
/// Note `member_count` is the **human** member count excluding bots (`chat_members.v1`), and
/// `bot_count` is the bot member count.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
pub struct Chat {
    pub id: String,
    /// Platform open chat id (`oc_...`), used as `shared_space_key` when present.
    #[serde(default)]
    pub oc: Option<String>,
    /// `p2p`, `group`, or `topic`.
    #[serde(default)]
    pub kind: String,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub external: Option<bool>,
    /// Human member count, excluding bots (`chat_members.v1`).
    #[serde(default)]
    pub member_count: Option<u32>,
    /// Bot member count (`chat_members.v1`).
    #[serde(default)]
    pub bot_count: Option<u32>,
    #[serde(default)]
    pub owner_id: Option<String>,
    #[serde(default)]
    pub avatar_url: Option<String>,
    /// Upstream static-resource key of the chat's avatar (`im_avatars.v1`).
    #[serde(default)]
    pub avatar_key: Option<String>,
    /// Gateway media proxy ref (`a.c.<chat>.<b64url_key>`) downloadable via `GET /v0/media/{ref}`.
    #[serde(default)]
    pub avatar_ref: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct ChatListPage {
    #[serde(default)]
    pub items: Vec<Chat>,
    #[serde(default)]
    pub next_cursor: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct ChatMember {
    #[serde(flatten)]
    pub user: User,
    #[serde(default)]
    pub role: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct ChatMembersPage {
    #[serde(default)]
    pub items: Vec<ChatMember>,
    #[serde(default)]
    pub next_cursor: Option<String>,
    /// `true` when this page reaches the end of the chat's member list (`chat_members.v1`).
    /// `None` / absent is treated fail-closed as incomplete (`false`).
    #[serde(default)]
    pub complete: Option<bool>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
pub struct Mention {
    /// A user id or `all`.
    #[serde(default)]
    pub user: String,
    #[serde(default)]
    pub name: Option<String>,
}

/// Real `openlark-protocol::types::PostAttachment` (`post_rich.v1` / `card_raw.v1`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
pub struct GwAttachment {
    #[serde(rename = "type", default)]
    pub kind: String,
    #[serde(rename = "ref", default)]
    pub media: String,
    #[serde(default)]
    pub key: Option<String>,
    #[serde(default)]
    pub aliases: Vec<String>,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub mime: Option<String>,
    #[serde(default)]
    pub size: Option<u64>,
    #[serde(default)]
    pub width: Option<u32>,
    #[serde(default)]
    pub height: Option<u32>,
}

/// One action resolved from an inbound card's action table (`card_raw.v1`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
pub struct GwCardActionLink {
    /// `get`, `post`, `lark_command`, `open_url`, or `unknown`.
    #[serde(default)]
    pub method: String,
    /// Browsable `http(s)` or `mailto` destination when the action opens a URL.
    #[serde(default)]
    pub url: Option<String>,
}

/// Real `openlark-protocol::types::Content`. `type` selects which fields are populated.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
pub struct Content {
    #[serde(rename = "type", default)]
    pub kind: String,
    #[serde(default)]
    pub text: Option<String>,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub markdown: Option<String>,
    /// Media reference of an `image` or `file` message.
    #[serde(rename = "ref", default)]
    pub media: Option<String>,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub size: Option<u64>,
    #[serde(default)]
    pub mime: Option<String>,
    #[serde(default)]
    pub width: Option<u32>,
    #[serde(default)]
    pub height: Option<u32>,
    #[serde(default)]
    pub summary: Option<String>,
    #[serde(default)]
    pub lark_type: Option<String>,
    #[serde(default)]
    pub native_url: Option<String>,
    /// Raw Lark `SystemContent.Type` code when non-zero (`system_messages.v1`).
    #[serde(default)]
    pub system_type: Option<i32>,
    /// True when a `system` payload could not be decoded or expanded (`system_messages.v1`).
    #[serde(default)]
    pub unknown: bool,
    /// Machine reason code when `unknown` is true (`decode_error`, `missing_template`, `empty_expansion`).
    #[serde(default)]
    pub reason: Option<String>,
    /// Embedded resources in `post` (`post_rich.v1`) and `card` (`card_raw.v1`).
    #[serde(default)]
    pub attachments: Vec<GwAttachment>,
    /// Action entries keyed by action id (`card_raw.v1`, `BTreeMap<String, CardActionLink>`).
    #[serde(default)]
    pub actions: BTreeMap<String, GwCardActionLink>,
    /// Sanitized structured JSON card payload (`card_raw.v1`, Card 1.0 / 2.0).
    #[serde(default)]
    pub raw: Option<Value>,
    /// True when an upstream JSON card existed but `raw` was omitted for frame budget (`card_raw.v1`).
    #[serde(default)]
    pub raw_omitted: bool,
    /// Card schema version (`"1.0"`, `"2.0"`), when known (`card_raw.v1`).
    #[serde(default)]
    pub schema: Option<String>,
    /// Lark card id, when present (`card_raw.v1`).
    #[serde(default)]
    pub card_id: Option<String>,
}

/// Real `openlark-protocol::types::Message`.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
pub struct Message {
    pub id: String,
    /// Open-platform `om_` id (`om` in `openlark-protocol::types::Message`).
    #[serde(default)]
    pub om: Option<String>,
    /// The gateway's id of the chat.
    pub chat: String,
    /// Root message id of a reply quote chain or native thread, when present.
    #[serde(default)]
    pub root: Option<String>,
    /// Native thread id when the message belongs to a native thread
    /// (omitted for plain main-timeline quote replies).
    #[serde(default)]
    pub thread: Option<String>,
    /// The message this one quotes / answers.
    #[serde(default)]
    pub parent: Option<String>,
    #[serde(default)]
    pub sender: User,
    pub created_ms: i64,
    #[serde(default)]
    pub edited_ms: Option<i64>,
    #[serde(default)]
    pub recalled: bool,
    #[serde(default)]
    pub content: Content,
    #[serde(default)]
    pub mentions: Vec<Mention>,
    #[serde(default)]
    pub from_app: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct HistoryPage {
    /// Oldest first.
    #[serde(default)]
    pub items: Vec<Message>,
    #[serde(default)]
    pub prev: Option<String>,
    #[serde(default)]
    pub next: Option<String>,
}

/// The chat of a change: its id, or the whole object.
#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub enum ChatRef {
    Id(String),
    Chat(Box<Chat>),
}

impl ChatRef {
    pub fn id(&self) -> &str {
        match self {
            Self::Id(id) => id,
            Self::Chat(c) => &c.id,
        }
    }
}

/// Structured reaction delta on a `kind = "reaction"` [`Change`] (`reactions_events.v1`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
pub struct GwReactionChange {
    /// `"add"` or `"remove"`.
    #[serde(default)]
    pub action: String,
    /// Lark emoji key (e.g. `THUMBSUP`, `OK`, `DONE`).
    #[serde(default)]
    pub emoji: String,
    /// Who added or removed the reaction (hydrated profile when known).
    #[serde(default)]
    pub user: User,
    /// Lark-side reaction time in milliseconds when known, else gateway observation time.
    #[serde(default)]
    pub at_ms: Option<i64>,
    /// True when `user.id` is the signed-in account.
    #[serde(default)]
    pub mine: bool,
    /// True when initiated via this gateway (`reactions.add` / `reactions.remove`).
    #[serde(default)]
    pub auto: bool,
}

/// One reacting user returned inside `reactions.list` (`reactions_events.v1`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
pub struct GwReactionActor {
    #[serde(default)]
    pub user: User,
    /// Lark-side reaction time in milliseconds, when reported.
    #[serde(default)]
    pub at_ms: Option<i64>,
    /// True when this actor is the signed-in account.
    #[serde(default)]
    pub mine: bool,
}

/// Aggregated reaction entry for one emoji on a message (`reactions.list`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
pub struct GwReactionCount {
    #[serde(default)]
    pub emoji: String,
    #[serde(default)]
    pub count: u32,
    /// Internal user ids that reacted, when Lark lists them.
    #[serde(default)]
    pub users: Vec<String>,
    /// Whether the signed-in account reacted with this emoji (`reactions_events.v1`).
    #[serde(default)]
    pub mine: Option<bool>,
    /// Latest reaction update time in milliseconds, when reported (`reactions_events.v1`).
    #[serde(default)]
    pub updated_ms: Option<i64>,
    /// Per-user hydrated profiles and timestamps (`reactions_events.v1`).
    #[serde(default)]
    pub actors: Vec<GwReactionActor>,
}

/// Reactions belonging to one message in `reactions.list`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
pub struct GwMessageReactions {
    #[serde(default)]
    pub message: String,
    #[serde(default)]
    pub reactions: Vec<GwReactionCount>,
}

/// Response of `reactions.list`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct GwReactionsPage {
    #[serde(default)]
    pub items: Vec<GwMessageReactions>,
}

/// Real `openlark-protocol::change::Change`. `message` stays raw so an unparseable entry still advances seq.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct Change {
    pub seq: u64,
    #[serde(default)]
    pub kind: String,
    /// `upsert`, `update`, `recall`, `delete`.
    #[serde(default)]
    pub op: Option<String>,
    #[serde(default)]
    pub message: Option<Value>,
    #[serde(default)]
    pub message_id: Option<String>,
    #[serde(default)]
    pub chat: Option<ChatRef>,
    /// Structured reaction add/remove delta on `kind = "reaction"` changes (`reactions_events.v1`).
    #[serde(default)]
    pub reaction: Option<GwReactionChange>,
    /// Id of a non-IM object (`calendar`, `meeting`, `person`, `team`).
    #[serde(default)]
    pub object_id: Option<String>,
    #[serde(default)]
    pub event: Option<Value>,
    /// `unavailable` when the gateway could not attach the message.
    #[serde(default)]
    pub body: Option<String>,
    #[serde(default)]
    pub mine: bool,
    #[serde(default)]
    pub at_ms: Option<i64>,
    #[serde(default)]
    pub edited_ms: Option<i64>,
    /// `gap` only: first and last possibly-missing seq.
    #[serde(default)]
    pub from: Option<u64>,
    #[serde(default)]
    pub to: Option<u64>,
    /// A `gap` covers positions of `chats` (all chats when empty).
    #[serde(default)]
    pub chats: Vec<String>,
}

#[derive(Debug, Clone, Copy, Default, Deserialize)]
pub struct Subscribed {
    #[serde(default)]
    pub after: u64,
    #[serde(default)]
    pub head: u64,
    #[serde(default)]
    pub earliest: u64,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct PushStatus {
    #[serde(default)]
    pub connected: bool,
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub reason: Option<String>,
}

/// One department node in `org.v1` responses (`Department` and `DepartmentNode`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
pub struct GwDepartment {
    #[serde(default)]
    pub id: Option<String>,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub parent: Option<String>,
}

/// One department path returned inside `people.get` (`departments.paths[]`).
#[derive(Debug, Clone, Default, Deserialize)]
pub struct GwDepartmentPath {
    #[serde(default = "default_true_wire")]
    pub accessible: bool,
    #[serde(default)]
    pub nodes: Vec<GwDepartment>,
}

const fn default_true_wire() -> bool {
    true
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct GwDepartmentPaths {
    #[serde(default)]
    pub paths: Vec<GwDepartmentPath>,
}

/// Real `openlark-protocol::org::PersonStatus`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct GwPersonStatus {
    #[serde(default)]
    pub resigned: bool,
    #[serde(default)]
    pub frozen: bool,
    #[serde(default)]
    pub guest: bool,
    #[serde(default = "default_true_wire")]
    pub registered: bool,
}

impl Default for GwPersonStatus {
    fn default() -> Self {
        Self { resigned: false, frozen: false, guest: false, registered: true }
    }
}

/// Real `openlark-protocol::org::Person` (`people.batch`, `org.department`, `org.report_line`, `org.reports`).
#[derive(Debug, Clone, Default, Deserialize)]
pub struct Person {
    #[serde(flatten)]
    pub user: User,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub status: GwPersonStatus,
    #[serde(default)]
    pub bot_app_id: Option<String>,
}

impl Person {
    /// Active status honoring `openlark-protocol::org::PersonStatus` (`!resigned && !frozen`).
    pub fn is_active(&self) -> bool {
        !self.status.resigned && !self.status.frozen
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct People {
    #[serde(default)]
    pub people: Vec<Person>,
    #[serde(default)]
    pub missing: Vec<String>,
}

/// Real `openlark-protocol::org::PeopleGetResult`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct GwPersonCard {
    #[serde(default)]
    pub person: Option<Person>,
    #[serde(default)]
    pub manager: Option<String>,
    #[serde(default)]
    pub departments: Option<GwDepartmentPaths>,
    #[serde(default)]
    pub leads_departments: bool,
}

/// Real `openlark-protocol::org::OrgRootResult`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct GwOrgRoot {
    #[serde(default)]
    pub departments: Vec<GwDepartment>,
}

/// Real `openlark-protocol::org::OrgDepartmentResult`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct GwOrgDepartment {
    #[serde(default)]
    pub department: Option<GwDepartment>,
    #[serde(default)]
    pub path: Vec<GwDepartment>,
    #[serde(default)]
    pub sub_departments: Vec<GwDepartment>,
    #[serde(default)]
    pub members: Vec<Person>,
    #[serde(default)]
    pub cursor: Option<String>,
}

/// One entry in `org.report_line` (`chain[]`) or `org.reports` (`items[]`).
#[derive(Debug, Clone, Default, Deserialize)]
pub struct GwOrgChainEntry {
    #[serde(default)]
    pub person: Option<Person>,
    #[serde(default)]
    pub department: Option<String>,
    #[serde(default)]
    pub kind: Option<String>,
}

/// Real `openlark-protocol::org::OrgReportLineResult`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct GwOrgReportLine {
    #[serde(default)]
    pub chain: Vec<GwOrgChainEntry>,
}

/// Real `openlark-protocol::org::OrgReportsResult`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct GwOrgReports {
    #[serde(default)]
    pub items: Vec<GwOrgChainEntry>,
    #[serde(default)]
    pub cursor: Option<String>,
}

/// Real `openlark-protocol::org::PersonHit`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct GwPeopleSearchHit {
    pub user: User,
    #[serde(default)]
    pub subtitle: Option<String>,
    #[serde(default)]
    pub avatar_key: Option<String>,
    #[serde(default)]
    pub chat: Option<String>,
}

/// Real `openlark-protocol::org::PeopleSearchResult`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct GwPeopleSearchPage {
    #[serde(default)]
    pub items: Vec<GwPeopleSearchHit>,
    #[serde(default)]
    pub cursor: Option<String>,
    #[serde(default)]
    pub total: Option<u32>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_change_keeps_its_position_whatever_it_carries() {
        let c: Change = serde_json::from_value(json!({"seq": 9, "kind": "calendar", "event": {"x": 1}})).unwrap();
        assert_eq!((c.seq, c.kind.as_str()), (9, "calendar"));
        let c: Change =
            serde_json::from_value(json!({"seq": 10, "kind": "message", "op": "upsert", "chat": "7", "mine": true}))
                .unwrap();
        assert_eq!(c.chat.unwrap().id(), "7");
        assert!(c.mine);
        let c: Change =
            serde_json::from_value(json!({"seq": 11, "kind": "message", "chat": {"id": "8", "kind": "group"}}))
                .unwrap();
        assert_eq!(c.chat.unwrap().id(), "8");
    }

    #[test]
    fn a_message_reads_every_content_type() {
        let m: Message = serde_json::from_value(json!({"id": "5", "chat": "7", "sender": {"id": "1"},
            "created_ms": 1, "content": {"type": "file", "ref": "m.7.5.a", "name": "a.pdf", "size": 3}}))
        .unwrap();
        assert_eq!(m.content.media.as_deref(), Some("m.7.5.a"));
        let p: Person = serde_json::from_value(json!({
            "id": "1",
            "name": "Ada",
            "avatar_url": "https://cdn.example.com/u.png",
            "avatar_key": "v2_abc",
            "avatar_ref": "a.u.1.djJfYWJj"
        }))
        .unwrap();
        assert_eq!(p.user.id.as_str(), "1");
        assert!(p.is_active());
        assert_eq!(p.user.avatar_url.as_deref(), Some("https://cdn.example.com/u.png"));
        assert_eq!(p.user.avatar_key.as_deref(), Some("v2_abc"));
        assert_eq!(p.user.avatar_ref.as_deref(), Some("a.u.1.djJfYWJj"));

        let group_chat: Chat = serde_json::from_value(json!({
            "id": "c_group",
            "kind": "group",
            "name": "Core",
            "member_count": 4,
            "bot_count": 1,
            "avatar_key": "v2_chat_key",
            "avatar_ref": "a.c.c_group.djJfY2hhdF9rZXk"
        }))
        .unwrap();
        assert!(group_chat.avatar_url.is_none());
        assert_eq!(group_chat.member_count, Some(4));
        assert_eq!(group_chat.bot_count, Some(1));
        assert_eq!(group_chat.avatar_key.as_deref(), Some("v2_chat_key"));
        assert_eq!(group_chat.avatar_ref.as_deref(), Some("a.c.c_group.djJfY2hhdF9rZXk"));
    }
}
