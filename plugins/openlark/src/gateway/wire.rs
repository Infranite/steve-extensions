//! Lenient serde types for the `openlark-protocol v0` gateway interface.
//!
//! Only fields read by this plugin are deserialized; unknown future fields are ignored cleanly.
//! Optional extensions (G1/G2/G3 rich media, system messages, edits, member counts, tenant name)
//! default cleanly so older gateways continue to work without shims.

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
    pub email: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enterprise_email: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub en_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub avatar_url: Option<String>,
    /// Upstream static-resource key of the user's avatar (`im_avatars.v1`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub avatar_key: Option<String>,
    /// Gateway media proxy ref (`a.u.<user>.<b64url_key>`) downloadable via `GET /v0/media/{ref}`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub avatar_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub external: Option<bool>,
    /// `user`, `bot`, `app`, or `system`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Tenant {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub name: Option<String>,
    /// Optional explicit tenant kind reported by newer gateways (`enterprise` | `personal` | `community` | `unknown`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// Optional native Feishu tenant_tag (`0` = enterprise, `2` = personal/individual).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant_tag: Option<i32>,
    /// Optional verified corporate email domains reported by the gateway.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub verified_domains: Vec<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct Account {
    #[serde(default)]
    pub user: Option<User>,
    #[serde(default)]
    pub tenant: Option<Tenant>,
    /// `ok`, `expired` or `locked`.
    #[serde(default)]
    pub session: String,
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
    /// Gateway write policy: `self`, `allowlist`, `open`, or `forbidden`.
    #[serde(default)]
    pub write_mode: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Me {
    pub user: User,
    pub tenant: Tenant,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
pub struct Chat {
    pub id: String,
    /// Platform open chat id (`oc_...`), used as `shared_space_key` when present.
    #[serde(default)]
    pub oc: Option<String>,
    /// `p2p`, `self`, `group`, `topic`, or `channel`.
    #[serde(default)]
    pub kind: String,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub topic: Option<String>,
    #[serde(default)]
    pub avatar_url: Option<String>,
    /// Upstream static-resource key of the chat's avatar (`im_avatars.v1`).
    #[serde(default)]
    pub avatar_key: Option<String>,
    /// Gateway media proxy ref (`a.c.<chat>.<b64url_key>`) downloadable via `GET /v0/media/{ref}`.
    #[serde(default)]
    pub avatar_ref: Option<String>,
    #[serde(default)]
    pub external: Option<bool>,
    #[serde(default)]
    pub member_count: Option<u64>,
    #[serde(default)]
    pub human_member_count: Option<u32>,
    #[serde(default)]
    pub user_count: Option<u32>,
    #[serde(default)]
    pub bot_member_count: Option<u32>,
    #[serde(default)]
    pub bot_count: Option<u32>,
    #[serde(default)]
    pub archived: bool,
    #[serde(default)]
    pub native_url: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct ChatListPage {
    #[serde(default)]
    pub items: Vec<Chat>,
    #[serde(default)]
    pub next: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct ChatMember {
    #[serde(flatten)]
    pub user: User,
    #[serde(default)]
    pub role: Option<String>,
    #[serde(default)]
    pub joined_ms: Option<i64>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct ChatMembersPage {
    #[serde(default)]
    pub items: Vec<ChatMember>,
    #[serde(default)]
    pub next: Option<String>,
    #[serde(default)]
    pub complete: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
pub struct Mention {
    /// A user id, `all`, or `here`.
    #[serde(default)]
    pub user: String,
    #[serde(default)]
    pub name: Option<String>,
    /// Optional raw placeholder key in Feishu payloads (e.g. `@_user_1`).
    #[serde(default)]
    pub key: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
pub struct GwAttachment {
    #[serde(rename = "ref", default)]
    pub media: String,
    #[serde(rename = "type", default)]
    pub kind: String,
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
    #[serde(default)]
    pub duration_ms: Option<u64>,
    #[serde(default)]
    pub is_voice_note: bool,
    #[serde(default)]
    pub transcript: Option<String>,
    #[serde(default)]
    pub caption: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
pub struct GwCardHeader {
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub subtitle: Option<String>,
    #[serde(default)]
    pub tone: Option<String>,
    #[serde(default)]
    pub template: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
pub struct GwCardField {
    #[serde(default)]
    pub label: String,
    #[serde(default)]
    pub value: String,
    #[serde(default)]
    pub short: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
pub struct GwCardAction {
    #[serde(default)]
    pub kind: String,
    #[serde(default)]
    pub id: Option<String>,
    #[serde(default)]
    pub label: String,
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub style: Option<String>,
    #[serde(default)]
    pub disabled: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
pub struct GwReactionSummary {
    pub emoji: String,
    #[serde(default)]
    pub count: u32,
    #[serde(default)]
    pub reactors: Vec<String>,
    #[serde(default)]
    pub mine: bool,
}

/// A message body. `type` says which of the other fields are set.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
pub struct Content {
    #[serde(rename = "type", default)]
    pub kind: String,
    #[serde(default)]
    pub text: Option<String>,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub markdown: Option<String>,
    /// The media reference of an image, file, audio, video, or sticker.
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
    pub duration_ms: Option<u64>,
    #[serde(default)]
    pub is_voice_note: bool,
    #[serde(default)]
    pub transcript: Option<String>,
    #[serde(default)]
    pub caption: Option<String>,
    #[serde(default)]
    pub summary: Option<String>,
    #[serde(default)]
    pub lark_type: Option<String>,
    #[serde(default)]
    pub native_url: Option<String>,
    #[serde(default)]
    pub attachments: Vec<GwAttachment>,
    #[serde(default)]
    pub images: Vec<GwAttachment>,
    #[serde(default)]
    pub header: Option<GwCardHeader>,
    #[serde(default)]
    pub fields: Vec<GwCardField>,
    #[serde(default)]
    pub actions: Vec<GwCardAction>,
    #[serde(default)]
    pub footer: Option<String>,
    #[serde(default)]
    pub items: Vec<Message>,
    #[serde(default)]
    pub item_count: Option<u32>,
    #[serde(default)]
    pub expand_ref: Option<String>,
    #[serde(default)]
    pub object_kind: Option<String>,
    #[serde(default)]
    pub object_id: Option<String>,
    #[serde(default)]
    pub url: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
pub struct Message {
    pub id: String,
    #[serde(default)]
    pub platform_id: Option<String>,
    /// The gateway's id of the chat.
    pub chat: String,
    /// The thread id (or root message id) when the message belongs to a thread.
    #[serde(default)]
    pub thread: Option<String>,
    /// The root message id of a thread.
    #[serde(default)]
    pub root: Option<String>,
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
    pub deleted_ms: Option<i64>,
    #[serde(default)]
    pub delete_reason: Option<String>,
    #[serde(default)]
    pub content: Content,
    #[serde(default)]
    pub mentions: Vec<Mention>,
    #[serde(default)]
    pub reactions: Vec<GwReactionSummary>,
    #[serde(default)]
    pub native_url: Option<String>,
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

/// One journal entry. `message` stays raw so an entry the plugin cannot parse still moves cursor.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct Change {
    pub seq: u64,
    #[serde(default)]
    pub kind: String,
    /// `upsert`, `update`, `recall`, `delete`, `add`, `remove`, etc.
    #[serde(default)]
    pub op: Option<String>,
    #[serde(default)]
    pub message: Option<Value>,
    #[serde(default)]
    pub message_id: Option<String>,
    #[serde(default)]
    pub chat: Option<ChatRef>,
    /// `unavailable` when the gateway could not attach the message.
    #[serde(default)]
    pub body: Option<String>,
    #[serde(default)]
    pub mine: bool,
    #[serde(default)]
    pub at_ms: Option<i64>,
    #[serde(default)]
    pub edited_ms: Option<i64>,
    /// A `gap` covers positions of `chats` (all chats when empty).
    #[serde(default)]
    pub chats: Vec<String>,
    #[serde(default)]
    pub from_ms: Option<i64>,
    #[serde(default)]
    pub to_ms: Option<i64>,
    #[serde(default)]
    pub reason: Option<String>,
    /// Optional reaction / system / auth metadata.
    #[serde(default)]
    pub actor: Option<User>,
    #[serde(default)]
    pub emoji: Option<String>,
    #[serde(default)]
    pub reaction_id: Option<String>,
    #[serde(default)]
    pub notice_kind: Option<String>,
    #[serde(default)]
    pub text: Option<String>,
    #[serde(default)]
    pub auth_state: Option<String>,
    #[serde(default)]
    pub write_mode: Option<String>,
    #[serde(default)]
    pub reason_code: Option<String>,
    /// Calendar / non-IM object identifier.
    #[serde(default)]
    pub object_id: Option<String>,
    #[serde(default)]
    pub event: Option<Value>,
    /// Interactive card callback (`kind = "interaction"` / `"interaction_expired"`).
    #[serde(default)]
    pub interaction_id: Option<String>,
    #[serde(default)]
    pub deadline_ms: Option<u32>,
    #[serde(default)]
    pub action_id: Option<String>,
    #[serde(default)]
    pub values: std::collections::BTreeMap<String, String>,
    #[serde(default)]
    pub thread: Option<String>,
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
}

/// One department node in `org.v1` responses.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
pub struct GwDepartment {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub parent_id: Option<String>,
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

/// A user's directory profile (`people.batch`, `org.department`, `org.report_line`, `org.reports`).
#[derive(Debug, Clone, Default, Deserialize)]
pub struct Person {
    #[serde(flatten)]
    pub user: User,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub job_title: Option<String>,
    #[serde(default)]
    pub manager_id: Option<String>,
    #[serde(default)]
    pub manager: Option<String>,
    #[serde(default)]
    pub department_chain: Vec<GwDepartment>,
    #[serde(default = "default_true_wire")]
    pub active: bool,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct People {
    #[serde(default)]
    pub people: Vec<Person>,
}

/// Response of `people.get`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct GwPersonCard {
    #[serde(default)]
    pub person: Option<Person>,
    #[serde(default)]
    pub manager: Option<String>,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub departments: Option<GwDepartmentPaths>,
}

/// Response of `org.root`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct GwOrgRoot {
    #[serde(default)]
    pub departments: Vec<GwDepartment>,
    #[serde(default)]
    pub next: Option<String>,
    #[serde(default)]
    pub cursor: Option<String>,
    #[serde(default)]
    pub has_more: Option<bool>,
}

/// Response of `org.department`.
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
    pub next: Option<String>,
    #[serde(default)]
    pub cursor: Option<String>,
    #[serde(default)]
    pub has_more: Option<bool>,
}

/// One entry in `org.report_line` (`chain[]`) or `org.reports` (`items[]`).
#[derive(Debug, Clone, Default, Deserialize)]
pub struct GwOrgChainEntry {
    #[serde(default)]
    pub person: Option<Person>,
    #[serde(default)]
    pub relationship: Option<String>,
}

/// Response of `org.report_line`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct GwOrgReportLine {
    #[serde(default)]
    pub chain: Vec<GwOrgChainEntry>,
}

/// Response of `org.reports`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct GwOrgReports {
    #[serde(default)]
    pub items: Vec<GwOrgChainEntry>,
    #[serde(default)]
    pub next: Option<String>,
}

/// One hit in `people.search`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct GwPeopleSearchHit {
    #[serde(default)]
    pub user: Option<Person>,
    #[serde(flatten)]
    pub flat: Option<Person>,
}

/// Response of `people.search`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct GwPeopleSearchPage {
    #[serde(default)]
    pub items: Vec<GwPeopleSearchHit>,
    #[serde(default)]
    pub next: Option<String>,
    #[serde(default)]
    pub cursor: Option<String>,
    #[serde(default)]
    pub has_more: Option<bool>,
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
        assert_eq!(p.user.avatar_url.as_deref(), Some("https://cdn.example.com/u.png"));
        assert_eq!(p.user.avatar_key.as_deref(), Some("v2_abc"));
        assert_eq!(p.user.avatar_ref.as_deref(), Some("a.u.1.djJfYWJj"));

        let group_chat: Chat = serde_json::from_value(json!({
            "id": "c_group",
            "kind": "group",
            "name": "Core",
            "avatar_key": "v2_chat_key",
            "avatar_ref": "a.c.c_group.djJfY2hhdF9rZXk"
        }))
        .unwrap();
        assert!(group_chat.avatar_url.is_none());
        assert_eq!(group_chat.avatar_key.as_deref(), Some("v2_chat_key"));
        assert_eq!(group_chat.avatar_ref.as_deref(), Some("a.c.c_group.djJfY2hhdF9rZXk"));
    }
}
