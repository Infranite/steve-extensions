//! Feishu / Lark <-> `channel.v2` typed mapping layer.
//!
//! All Feishu-specific interpretation (realm derivation, principal identity keys, member counts,
//! `@_user_N` / `<at ...>` mention stripping, rich-text `post` parsing, card extraction, system
//! message classification, outbound rendering + degradation codes, and gateway error taxonomy)
//! lives here so Steve Hub and Web UI stay 100% platform-agnostic.

use std::collections::HashMap;

use serde_json::{Map, Value, json};
use steve_channel_api::{
    ActorOrigin, AssetId, AttachmentRef, ChannelError, ChannelErrorCode, ChannelLimits, ContentBlock, ContentFidelity,
    ContentProvenance, DegradationCode, DeleteReason, DepartmentId, DepartmentRef, ErrorScope, ExternalBoundary,
    IdempotencyKey, IdentityKey, IdentityKeyKind, InlineNode, MAX_DEPT_CHAIN_DEPTH, MAX_REALM_CODE_BYTES,
    MAX_TENANT_NAME_BYTES, MediaKind, MemberRole, MentionTarget, MessageContent, MessageCreatedEvent,
    MessageDeletedInfo, MessageLocator, MessageSourceId, NameResolutionSource, OrgMemberProfile, OrgPersonRecord,
    PlatformMessageId, PrincipalId, PrincipalKind, PrincipalRef, RealmId, RemoteSpaceId, RetryDirective, SpaceKind,
    SpaceMember, SpaceMetadata, SystemNoticeEvent, SystemNoticeKind, TenantInfo, TenantKind, TextStyleFlags, ThreadId,
    TimestampMs, UnsupportedBlock, UnsupportedCategory, is_valid_opaque_id, is_valid_path_segment_id,
};

use crate::gateway::client::GwError;
use crate::gateway::link::Identity;
use crate::gateway::wire::{
    Chat, ChatMember, Content, GwAttachment, GwDepartment, GwPersonCard, Mention, Message, Person, User,
};

/// Consumer email domains that MUST NOT be treated as verified corporate enterprise domains.
const CONSUMER_EMAIL_DOMAINS: &[&str] = &[
    "gmail.com",
    "qq.com",
    "163.com",
    "126.com",
    "yeah.net",
    "foxmail.com",
    "outlook.com",
    "hotmail.com",
    "live.com",
    "icloud.com",
    "me.com",
    "yahoo.com",
    "proton.me",
    "protonmail.com",
];

/// Known Lark `SystemContent.Type` integer codes emitted by `openlark-gateway` (`system_messages.v1`).
const LARK_SYSTEM_TYPE_CHAT_RENAMED: i32 = 1;
const LARK_SYSTEM_TYPE_MEMBER_INVITED: i32 = 7;
const LARK_SYSTEM_TYPE_CALL_ENDED: i32 = 96;

/// Lark error code for a withdrawn or deleted target/root message (`ErrorData.lark_code`).
pub const LARK_CODE_MESSAGE_WITHDRAWN: i64 = 230_011;

/// Lark rate-limit error codes reported via `ErrorData.lark_code`.
const LARK_RATE_LIMIT_CODES: &[i64] = &[230_020, 230_049, 99_991_400];

/// Maximum accepted byte length of a direct public HTTPS avatar URL.
const MAX_AVATAR_URL_BYTES: usize = 2048;

/// Strict public cookie-free Feishu / Lark static-resource CDN host suffixes (`im_avatars.v1`).
const TRUSTED_LARK_AVATAR_CDN_SUFFIXES: &[&str] = &[".feishucdn.com", ".larksuitecdn.com", ".larkcdn.com"];

/// Protocol prefix identifying Feishu / Lark shared open chat IDs (`oc_...`).
pub const OPEN_CHAT_ID_PREFIX: &str = "oc_";

/// Maximum accepted byte length of an open chat ID (`oc_...`), matching `openlark-gateway`.
pub const MAX_OPEN_CHAT_ID_BYTES: usize = 128;

/// Gateway `Chat.kind` value for 1:1 direct-message spaces (always stay on gateway IDs).
const CHAT_KIND_DIRECT: &str = "p2p";

/// Gateway `Chat.kind` value for topic-group / forum spaces.
const CHAT_KIND_TOPIC: &str = "topic";

fn is_valid_dns_subdomain_prefix(prefix: &str) -> bool {
    if prefix.is_empty() {
        return false;
    }
    prefix.split('.').all(|label| {
        let bytes = label.as_bytes();
        !bytes.is_empty()
            && bytes.len() <= 63
            && bytes[0].is_ascii_alphanumeric()
            && bytes[bytes.len() - 1].is_ascii_alphanumeric()
            && bytes.iter().all(|b| b.is_ascii_alphanumeric() || *b == b'-')
    })
}

fn is_trusted_lark_avatar_cdn_host(host: &str) -> bool {
    let lower = host.to_ascii_lowercase();
    if lower.ends_with('.') {
        return false;
    }
    TRUSTED_LARK_AVATAR_CDN_SUFFIXES
        .iter()
        .any(|suffix| lower.strip_suffix(suffix).is_some_and(is_valid_dns_subdomain_prefix))
}

/// Validates a direct public cookie-free Feishu / Lark CDN avatar URL using a strict host
/// allowlist and default HTTPS port requirement (never a blocklist).
///
/// Any URL outside the trusted CDN allowlist returns `None`; callers still receive `avatar_ref`
/// (`avatar_asset_id`) for authenticated proxy download via `media.download`.
pub fn sanitize_avatar_url(raw: Option<&str>) -> Option<String> {
    let trimmed = raw?.trim();
    if trimmed.is_empty()
        || trimmed.len() > MAX_AVATAR_URL_BYTES
        || trimmed.chars().any(|c| c.is_control() || c.is_whitespace())
    {
        return None;
    }
    let parsed = url::Url::parse(trimmed).ok()?;
    if parsed.scheme() != "https"
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.port().is_some()
    {
        return None;
    }
    match parsed.host()? {
        url::Host::Domain(host) if is_trusted_lark_avatar_cdn_host(host) => {}
        _ => return None,
    }
    let normalized = parsed.to_string();
    (normalized.len() <= MAX_AVATAR_URL_BYTES).then_some(normalized)
}

/// True when `raw` is a valid opaque ID AND a single safe URL path segment
/// (delegates directly to `steve_channel_api::is_valid_path_segment_id`).
pub fn is_safe_media_segment(raw: &str) -> bool {
    is_valid_path_segment_id(raw)
}

/// Validates a gateway avatar media ref (`a.c.*` / `a.u.*`) as a URL-segment-safe `channel.v2` [`AssetId`].
pub fn valid_avatar_asset_id(raw: Option<&str>) -> Option<AssetId> {
    let trimmed = raw?.trim();
    is_safe_media_segment(trimmed).then(|| AssetId::from(trimmed))
}

/// Context describing what kind of resource a gateway `not_found` error refers to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotFoundKind {
    Space,
    Message,
    Thread,
}

/// One outbound `@mention` entry matching `openlark-protocol::types::Mention`.
///
/// `name` is intentionally omitted so `openlark-gateway` always resolves the member's authoritative
/// profile display name rather than rejecting stale or missing client labels.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboundMention {
    pub user: String,
}

/// One outbound attachment matching `openlark-protocol::types::Content::{Image,File}`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboundAttachment {
    pub asset_id: AssetId,
    pub kind: MediaKind,
    pub name: Option<String>,
}

/// Outbound gateway payload derived from a [`MessageContent`] AST.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RenderedOutbound {
    pub text: String,
    pub title: Option<String>,
    pub markdown: Option<String>,
    pub mentions: Vec<OutboundMention>,
    pub attachments: Vec<OutboundAttachment>,
    pub degradations: Vec<DegradationCode>,
}

/// Stable `channel.v2` realm identifier for a Feishu tenant (`lark-<sanitized_tenant_id>`).
pub fn realm(tenant_id: &str) -> RealmId {
    let mut out = String::from("lark-");
    for b in tenant_id.trim().bytes() {
        if out.len() >= MAX_REALM_CODE_BYTES {
            break;
        }
        let ch = match b {
            b'a'..=b'z' | b'0'..=b'9' | b'.' | b'_' | b'-' => b as char,
            b'A'..=b'Z' => (b + 32) as char,
            _ => '-',
        };
        out.push(ch);
    }
    if out.len() == "lark-".len() {
        out.push_str("default");
    }
    RealmId::from(out)
}

/// Sanitizes an optional tenant display name to fit `MAX_TENANT_NAME_BYTES` with no control chars.
pub fn sanitize_tenant_name(raw: Option<&str>) -> Option<String> {
    let filtered: String = raw?.chars().filter(|c| !c.is_control()).collect();
    let trimmed = filtered.trim();
    if trimmed.is_empty() {
        return None;
    }
    let mut out = trimmed.to_string();
    if out.len() > MAX_TENANT_NAME_BYTES {
        let mut end = MAX_TENANT_NAME_BYTES;
        while !out.is_char_boundary(end) {
            end -= 1;
        }
        out.truncate(end);
        out = out.trim_end().to_string();
    }
    (!out.is_empty()).then_some(out)
}

/// Display name of a Feishu user (`name` falling back to `en_name`).
pub fn display(u: &User) -> Option<String> {
    u.name.as_deref().or(u.en_name.as_deref()).map(str::trim).filter(|s| !s.is_empty()).map(str::to_string)
}

/// Primary normalized email of a Feishu user (`enterprise_email` falling back to `email`).
pub fn primary_email(u: &User) -> Option<String> {
    emails(u).into_iter().next()
}

/// All normalized email addresses known for `u` (enterprise first, then personal, deduplicated).
pub fn emails(u: &User) -> Vec<String> {
    let mut out = Vec::new();
    for raw in [u.enterprise_email.as_deref(), u.email.as_deref()].into_iter().flatten() {
        let trimmed = raw.trim().to_ascii_lowercase();
        if !trimmed.is_empty() && !out.contains(&trimmed) {
            out.push(trimmed);
        }
    }
    out
}

/// Classifies the signed-in Feishu / Lark account into a platform-agnostic [`TenantInfo`].
///
/// `openlark-protocol::hello::Tenant` carries only `{ id, name }`, and `org.v1` is a static global
/// gateway feature announced for personal accounts too. Therefore we classify an account as
/// [`TenantKind::Enterprise`] ONLY when `user.enterprise_email` carries a non-consumer corporate
/// domain; without real enterprise evidence we fail closed to [`TenantKind::Unknown`] so personal
/// accounts are never misclassified as an enterprise organization.
pub fn classify_tenant(identity: &Identity) -> TenantInfo {
    let Some(corp_domain) = identity.user.enterprise_email.as_deref().and_then(extract_corporate_domain) else {
        return TenantInfo::unknown();
    };
    let clean_name = sanitize_tenant_name(identity.tenant_name.as_deref());
    TenantInfo {
        kind: TenantKind::Enterprise,
        tenant_key: Some(realm(&identity.tenant_id)),
        name: clean_name,
        verified_domains: vec![corp_domain],
    }
}

fn normalize_domain(raw: &str) -> Option<String> {
    let d = raw.trim().trim_start_matches('@').to_ascii_lowercase();
    if d.is_empty()
        || d.len() > MAX_TENANT_NAME_BYTES
        || !d.contains('.')
        || !d.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-'))
    {
        return None;
    }
    Some(d)
}

fn extract_corporate_domain(email: &str) -> Option<String> {
    let (_, domain_part) = email.trim().rsplit_once('@')?;
    let domain = normalize_domain(domain_part)?;
    if CONSUMER_EMAIL_DOMAINS.contains(&domain.as_str()) {
        return None;
    }
    Some(domain)
}

/// Maps a Feishu [`User`] into a strongly typed `channel.v2` [`PrincipalRef`] annotated with
/// [`NameResolutionSource`].
pub fn principal_ref_with_source(
    u: &User,
    avatar_override: Option<&str>,
    source_when_named: NameResolutionSource,
) -> PrincipalRef {
    let id =
        if is_valid_opaque_id(u.id.trim()) { PrincipalId::from(u.id.trim()) } else { PrincipalId::from("unknown") };
    let is_external = u.external == Some(true);
    let kind = match u.kind.as_deref().map(str::trim) {
        Some(k) if k.eq_ignore_ascii_case("bot") || k.eq_ignore_ascii_case("app") => PrincipalKind::Bot,
        Some(k) if k.eq_ignore_ascii_case("system") => PrincipalKind::System,
        _ if is_external => PrincipalKind::ExternalGuest,
        _ if id.as_str() == "unknown" => PrincipalKind::Unknown,
        _ => PrincipalKind::Human,
    };
    let avatar_url = sanitize_avatar_url(avatar_override.or(u.avatar_url.as_deref()));
    let avatar_asset_id = valid_avatar_asset_id(u.avatar_ref.as_deref());
    let mut cross_app_keys = Vec::new();
    if let Some(uid) = u.union_id.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        cross_app_keys.push(IdentityKey::new(IdentityKeyKind::UnionId, uid));
    }
    if let Some(email) = primary_email(u) {
        cross_app_keys.push(IdentityKey::new(IdentityKeyKind::Email, email));
    }
    let display_name = display(u);
    let name_source = Some(if display_name.is_some() { source_when_named } else { NameResolutionSource::Unresolved });
    PrincipalRef { id, kind, display_name, name_source, avatar_url, avatar_asset_id, is_external, cross_app_keys }
}

/// Maps a Feishu [`User`] carried inline in a message into a [`PrincipalRef`].
pub fn principal_ref(u: &User, avatar_override: Option<&str>) -> PrincipalRef {
    principal_ref_with_source(u, avatar_override, NameResolutionSource::MessageInline)
}

/// Propagates structural cross-app keys (`UnionId`, `Email`, `GlobalHandle`, `TenantUserId`)
/// from `self_principal` onto `principal` when `principal.id` is a valid non-unknown ID equal to
/// `self_principal.id`.
pub(crate) fn enrich_self_principal_keys(principal: &mut PrincipalRef, self_principal: &PrincipalRef) {
    let id = principal.id.as_str().trim();
    if id.is_empty() || id == "unknown" || principal.id != self_principal.id {
        return;
    }
    for key in &self_principal.cross_app_keys {
        if !principal.cross_app_keys.iter().any(|k| k.kind == key.kind && k.value == key.value) {
            principal.cross_app_keys.push(key.clone());
        }
    }
}

/// Maps a gateway `GwDepartment` node into a validated `channel.v2` [`DepartmentRef`].
pub fn department_ref(d: &GwDepartment) -> Option<DepartmentRef> {
    let id = d.id.as_deref()?.trim();
    if id.is_empty() || id == "0" || !is_valid_opaque_id(id) {
        return None;
    }
    let name = sanitize_tenant_name(d.name.as_deref()).unwrap_or_else(|| id.to_string());
    let parent_id = d
        .parent
        .as_deref()
        .map(str::trim)
        .filter(|p| !p.is_empty() && *p != "0" && is_valid_opaque_id(p))
        .map(DepartmentId::from);
    Some(DepartmentRef { id: DepartmentId::from(id), name, parent_id })
}

/// Maps a `people.get` response card into a validated [`OrgMemberProfile`].
pub fn org_member_profile_from_card(card: &GwPersonCard) -> OrgMemberProfile {
    let mut chain = Vec::new();
    if let Some(depts) = &card.departments
        && let Some(path) = depts.paths.iter().find(|p| p.accessible && !p.nodes.is_empty())
    {
        for node in &path.nodes {
            if chain.len() >= MAX_DEPT_CHAIN_DEPTH {
                break;
            }
            if let Some(dref) = department_ref(node) {
                chain.push(dref);
            }
        }
    }
    let manager_id = card.manager.as_deref().map(str::trim).filter(|s| is_valid_opaque_id(s)).map(PrincipalId::from);
    let active = card.person.as_ref().is_none_or(Person::is_active);
    OrgMemberProfile { department_chain: chain, title: None, manager_id, active }
}

/// Maps a gateway `org.v1` [`Person`] into a validated `channel.v2` [`OrgPersonRecord`].
pub fn org_person_record(p: &Person, fallback_tenant_key: Option<&RealmId>) -> Option<OrgPersonRecord> {
    org_person_record_from_user(&p.user, p.is_active(), fallback_tenant_key)
}

/// Maps a gateway [`User`] (e.g. `people.search` `PersonHit.user`) into a validated [`OrgPersonRecord`].
pub fn org_person_record_from_user(
    u: &User,
    active: bool,
    fallback_tenant_key: Option<&RealmId>,
) -> Option<OrgPersonRecord> {
    let id = u.id.trim();
    if !is_valid_opaque_id(id) {
        return None;
    }
    let principal = principal_ref_with_source(u, None, NameResolutionSource::Directory);
    let tenant_key = u
        .tenant_id
        .as_deref()
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .map(realm)
        .or_else(|| fallback_tenant_key.cloned());
    let rec =
        OrgPersonRecord { principal, tenant_key, department_chain: Vec::new(), title: None, manager_id: None, active };
    rec.validate().ok()?;
    Some(rec)
}

/// True when `id` is a valid Feishu / Lark shared open chat ID (`oc_...`, 4..=128 ASCII `[A-Za-z0-9_]`).
pub fn is_open_chat_id(id: &str) -> bool {
    id.starts_with(OPEN_CHAT_ID_PREFIX)
        && id.len() > OPEN_CHAT_ID_PREFIX.len()
        && id.len() <= MAX_OPEN_CHAT_ID_BYTES
        && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

/// True when `chat` represents a 1:1 direct-message space (`kind == "p2p"`).
pub fn is_direct_chat(chat: &Chat) -> bool {
    chat.kind.trim().eq_ignore_ascii_case(CHAT_KIND_DIRECT)
}

/// Returns the shared open chat ID (`oc_...`) when `chat` is a non-DM space with a valid `oc`,
/// or `None` for 1:1 DMs and chats whose `oc` is absent or invalid.
pub fn shared_open_chat_id(chat: &Chat) -> Option<&str> {
    if is_direct_chat(chat) {
        return None;
    }
    chat.oc.as_deref().map(str::trim).filter(|oc| is_open_chat_id(oc))
}

/// Canonical external `RemoteSpaceId` string for a gateway [`Chat`]: `oc_...` for groups and
/// topic groups when known, otherwise `chat.id`.
pub fn canonical_space_id(chat: &Chat) -> &str {
    shared_open_chat_id(chat).unwrap_or(chat.id.as_str())
}

/// Maps a Feishu [`Chat`] into `channel.v2` [`SpaceMetadata`] using `space_id` as the canonical
/// remote ID, preserving `openlark-protocol` member-count semantics (`Chat.member_count` = human
/// members excluding bots; `Chat.bot_count` = bots; total `member_count = humans + bots`).
///
/// Missing or blank `Chat.name` maps to `""` rather than falling back to the numeric gateway ID.
pub fn space_metadata_with_id(chat: &Chat, space_id: &str) -> SpaceMetadata {
    let kind = match chat.kind.trim().to_ascii_lowercase().as_str() {
        CHAT_KIND_DIRECT => SpaceKind::Direct,
        CHAT_KIND_TOPIC => SpaceKind::Forum,
        _ => SpaceKind::Group,
    };
    let name = chat.name.as_deref().map(str::trim).filter(|s| !s.is_empty()).map(str::to_string).unwrap_or_default();
    let human_member_count = chat.member_count;
    let bot_member_count = chat.bot_count;
    let member_count = match (human_member_count, bot_member_count) {
        (Some(h), Some(b)) => Some(u64::from(h) + u64::from(b)),
        (Some(h), None) => Some(u64::from(h)),
        (None, Some(b)) => Some(u64::from(b)),
        (None, None) => None,
    };
    let external_boundary = match chat.external {
        Some(true) => ExternalBoundary::HasExternal,
        Some(false) => ExternalBoundary::InternalOnly,
        None => ExternalBoundary::Unknown,
    };
    let shared_space_key = if is_direct_chat(chat) {
        None
    } else if is_open_chat_id(space_id) {
        Some(space_id.to_string())
    } else {
        shared_open_chat_id(chat).map(str::to_string)
    };
    SpaceMetadata {
        space_id: RemoteSpaceId::from(space_id.to_string()),
        kind,
        name,
        topic: None,
        avatar_url: sanitize_avatar_url(chat.avatar_url.as_deref()),
        avatar_asset_id: valid_avatar_asset_id(chat.avatar_ref.as_deref()),
        member_count,
        human_member_count,
        bot_member_count,
        external_boundary,
        shared_space_key,
        archived: false,
        native_url: None,
    }
}

/// Maps a Feishu [`Chat`] into `channel.v2` [`SpaceMetadata`] using [`canonical_space_id`].
pub fn space_metadata(chat: &Chat) -> SpaceMetadata {
    space_metadata_with_id(chat, canonical_space_id(chat))
}

/// Maps a Feishu [`ChatMember`] into a `channel.v2` [`SpaceMember`].
pub fn space_member(member: &ChatMember) -> SpaceMember {
    let principal = principal_ref_with_source(&member.user, None, NameResolutionSource::MemberScan);
    let role = match member.role.as_deref().map(|r| r.trim().to_ascii_lowercase()).as_deref() {
        Some("owner") => MemberRole::Owner,
        Some("admin") => MemberRole::Admin,
        _ if principal.kind == PrincipalKind::Bot => MemberRole::Bot,
        _ if principal.is_external => MemberRole::Guest,
        _ => MemberRole::Member,
    };
    SpaceMember { principal, role, joined_at: None }
}

/// True when a gateway message is a Feishu system notice (MUST emit `InboundEvent::SystemNotice`,
/// never `InboundEvent::MessageCreated`). Covers both `Content::System` (`type == "system"`)
/// and legacy pre-`system_messages.v1` `Content::Other` (`lark_type == "system"`).
pub fn is_system_message(msg: &Message) -> bool {
    msg.content.kind.eq_ignore_ascii_case("system")
        || msg.content.lark_type.as_deref().is_some_and(|t| t.eq_ignore_ascii_case("system"))
        || msg.sender.kind.as_deref().is_some_and(|k| k.eq_ignore_ascii_case("system"))
}

/// True when a gateway `search.messages` hit carries structured system-message metadata (used
/// when `messages.get` hydration fails so system notices never fall back to
/// `MessageCreatedEvent`). Omitted `sender_id` (`None`) is treated as unknown, not system.
pub fn is_system_search_hit(
    sender_id: Option<&str>,
    sender_kind: Option<&str>,
    content_type: Option<&str>,
    lark_type: Option<&str>,
) -> bool {
    sender_id.is_some_and(|id| {
        let trimmed = id.trim();
        trimmed.is_empty() || trimmed == "0"
    }) || sender_kind.is_some_and(|k| k.eq_ignore_ascii_case("system"))
        || content_type.is_some_and(|t| t.eq_ignore_ascii_case("system"))
        || lark_type.is_some_and(|t| t.eq_ignore_ascii_case("system"))
}

/// Classifies a Feishu system notice strictly from structured `Content::System.system_type`
/// (`entities.SystemContent.Type`). Never guesses from natural-language text substrings.
pub fn classify_system_notice(system_type: Option<i32>) -> SystemNoticeKind {
    match system_type {
        Some(LARK_SYSTEM_TYPE_CHAT_RENAMED) => SystemNoticeKind::SpaceRenamed,
        Some(LARK_SYSTEM_TYPE_MEMBER_INVITED) => SystemNoticeKind::MemberJoined,
        Some(LARK_SYSTEM_TYPE_CALL_ENDED) => SystemNoticeKind::CallActivity,
        _ => SystemNoticeKind::Other,
    }
}

/// Builds a [`SystemNoticeEvent`] from a Feishu system message (`system_messages.v1` or legacy
/// `lark_type == "system"`) using the caller-resolved canonical `space_id`. When no real expanded
/// text or summary exists, emits a structured [`UnsupportedCategory::System`] block (title `None`)
/// so Steve Hub & Web render a viewer-locale label instead of an English placeholder.
pub fn system_notice_from_message(msg: &Message, self_id: &str, space_id: RemoteSpaceId) -> SystemNoticeEvent {
    let resolved_text = if msg.content.unknown || msg.content.kind.eq_ignore_ascii_case("other") {
        msg.content
            .summary
            .as_deref()
            .or(msg.content.text.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty() && !is_forbidden_placeholder(s))
            .map(str::to_string)
    } else {
        msg.content
            .text
            .as_deref()
            .or(msg.content.summary.as_deref())
            .or(msg.content.markdown.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty() && !is_forbidden_placeholder(s))
            .map(str::to_string)
    };
    let platform_type = msg
        .content
        .system_type
        .map(|code| format!("feishu_system_{code}"))
        .unwrap_or_else(|| "feishu_system".to_string());
    let content = match resolved_text {
        Some(text) => {
            let inlines = parse_inlines_with_mentions(&text, &msg.mentions, self_id);
            let fidelity = if msg.content.unknown { ContentFidelity::SummaryOnly } else { ContentFidelity::Full };
            MessageContent::from_blocks(
                vec![ContentBlock::Paragraph { inlines }],
                ContentProvenance {
                    fidelity,
                    native_url: msg.content.native_url.clone(),
                    platform_type: Some(platform_type),
                },
            )
        }
        None => {
            let fallback_summary = match msg.content.system_type {
                Some(code) => format!("Feishu system notice (type {code})"),
                None => "Space system activity".to_string(),
            };
            MessageContent::unsupported(UnsupportedBlock {
                platform_type,
                category: UnsupportedCategory::System,
                title: None,
                summary: Some(fallback_summary),
                native_url: msg.content.native_url.clone(),
            })
        }
    };
    let notice_kind = classify_system_notice(msg.content.system_type);
    let sender_id = msg.sender.id.trim();
    let is_system_sender = sender_id.is_empty()
        || sender_id == "0"
        || msg.sender.kind.as_deref().is_some_and(|k| k.eq_ignore_ascii_case("system"));
    let actor = if is_system_sender { None } else { Some(principal_ref(&msg.sender, None)) };
    SystemNoticeEvent {
        space_id,
        // Plain main-timeline quote replies leave `msg.thread` unset; only native threads populate it.
        thread_id: msg.thread.as_deref().filter(|s| is_valid_opaque_id(s)).map(ThreadId::from),
        notice_kind,
        content,
        actor,
    }
}

/// Maps a Feishu gateway [`Message`] into `channel.v2` [`MessageCreatedEvent`] using the
/// caller-resolved canonical `space_id`.
pub fn message_created(
    msg: &Message,
    self_id: &str,
    actor_origin: ActorOrigin,
    is_backfill: bool,
    space_id: RemoteSpaceId,
) -> MessageCreatedEvent {
    let locator = MessageLocator {
        space_id: space_id.clone(),
        source_id: Some(MessageSourceId::from(msg.id.clone())),
        platform_id: msg.om.as_deref().filter(|s| is_valid_opaque_id(s)).map(PlatformMessageId::from),
    };
    let thread_id = msg.thread.as_deref().filter(|s| is_valid_opaque_id(s)).map(ThreadId::from);
    // Reply-tree root comes strictly from `msg.root`; never synthesize from `msg.thread`.
    let root_locator = msg
        .root
        .as_deref()
        .filter(|s| is_valid_opaque_id(s))
        .map(|root_id| MessageLocator::from_source(space_id.clone(), root_id));
    let reply_to = msg
        .parent
        .as_deref()
        .filter(|s| is_valid_opaque_id(s))
        .map(|parent_id| MessageLocator::from_source(space_id.clone(), parent_id));

    let (content, mentions_self) = message_content(msg, self_id);
    let deleted = msg.recalled.then(|| MessageDeletedInfo {
        deleted_at: TimestampMs::new(msg.created_ms),
        reason: DeleteReason::RecalledBySender,
    });

    MessageCreatedEvent {
        locator,
        thread_id,
        root_locator,
        reply_to,
        sender: principal_ref(&msg.sender, None),
        actor_origin,
        content,
        created_at: TimestampMs::new(msg.created_ms),
        edited_at: msg.edited_ms.map(TimestampMs::new),
        mentions_self,
        is_backfill,
        reactions: Vec::new(),
        deleted,
    }
}

/// Converts Feishu [`Message`] content into the `channel.v2` three-layer [`MessageContent`] AST
/// and returns `(content, mentions_self)`.
pub fn message_content(msg: &Message, self_id: &str) -> (MessageContent, bool) {
    let c = &msg.content;
    let native_url = c.native_url.clone();
    let platform_type = c.lark_type.clone().or_else(|| (!c.kind.is_empty()).then(|| c.kind.clone()));

    let mut content = match c.kind.trim().to_ascii_lowercase().as_str() {
        "text" => {
            let text = c.text.as_deref().unwrap_or("");
            let blocks = parse_markdown_blocks(text, &msg.mentions, self_id);
            let blocks = ensure_non_empty_blocks(blocks, text, &msg.mentions, self_id);
            MessageContent::from_blocks(
                blocks,
                ContentProvenance { fidelity: ContentFidelity::Full, native_url, platform_type },
            )
        }
        "post" => {
            let mut blocks = Vec::new();
            if let Some(title) = c.title.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                blocks.push(ContentBlock::Heading {
                    level: 3,
                    inlines: parse_inlines_with_mentions(title, &msg.mentions, self_id),
                });
            }
            if let Some(body) = c.markdown.as_deref().or(c.text.as_deref()).filter(|s| !s.trim().is_empty()) {
                blocks.extend(parse_markdown_blocks(body, &msg.mentions, self_id));
            }
            append_embedded_attachments(&mut blocks, c);
            if blocks.is_empty() {
                blocks.push(ContentBlock::Paragraph { inlines: vec![InlineNode::text("(empty rich post)")] });
            }
            MessageContent::from_blocks(
                blocks,
                ContentProvenance { fidelity: ContentFidelity::Full, native_url, platform_type },
            )
        }
        "image" | "file" => {
            let kind = media_kind_from_str(&c.kind);
            let mut blocks = Vec::new();
            if let Some(att) = content_primary_attachment(c, kind) {
                blocks.push(ContentBlock::Attachment { attachment: att });
            }
            if blocks.is_empty() {
                return (
                    unsupported_content(
                        platform_type.as_deref().unwrap_or("media"),
                        UnsupportedCategory::Media,
                        c.name.clone().or_else(|| c.title.clone()),
                        c.summary.clone().or_else(|| Some(format!("Feishu {} attachment", kind.code()))),
                        native_url,
                    ),
                    false,
                );
            }
            MessageContent::from_blocks(
                blocks,
                ContentProvenance { fidelity: ContentFidelity::Full, native_url, platform_type },
            )
        }
        "card" => crate::card::map_card_content(c, &msg.mentions, self_id, native_url, platform_type),
        other => {
            const STICKER_PLACEHOLDER: &str = "[表情包]";
            let ptype = c
                .lark_type
                .as_deref()
                .filter(|s| !s.trim().is_empty())
                .or_else(|| (!other.is_empty() && other != "other").then_some(other))
                .unwrap_or("feishu_other");
            if ptype.eq_ignore_ascii_case("sticker") {
                // Feishu's OpenAPI (`im/v1/message-resource/get` & `message_content`) explicitly
                // disallows downloading sticker resources, and `openlark-gateway` only forwards a
                // `[sticker]` summary; emit a clean plain-text placeholder instead of an action card.
                MessageContent::from_blocks(
                    vec![ContentBlock::Paragraph { inlines: vec![InlineNode::text(STICKER_PLACEHOLDER)] }],
                    ContentProvenance {
                        fidelity: ContentFidelity::SummaryOnly,
                        native_url,
                        platform_type: Some("sticker".to_string()),
                    },
                )
            } else {
                let category = match ptype {
                    "hongbao" | "red_packet" | "transfer" => UnsupportedCategory::Financial,
                    "interactive" | "card" => UnsupportedCategory::Card,
                    "system" => UnsupportedCategory::System,
                    "media" | "video" | "audio" => UnsupportedCategory::Media,
                    _ => UnsupportedCategory::AppObject,
                };
                let title = c.title.as_deref().map(str::trim).filter(|s| !s.is_empty() && !is_forbidden_placeholder(s));
                let summary = c
                    .summary
                    .as_deref()
                    .or(c.text.as_deref())
                    .map(str::trim)
                    .filter(|s| !s.is_empty() && !is_forbidden_placeholder(s));
                let (final_title, final_summary) = match (title, summary) {
                    (Some(t), s) => (Some(t.to_string()), s.map(str::to_string)),
                    (None, Some(s)) => {
                        match s.split_once(": ").filter(|(a, b)| !a.trim().is_empty() && !b.trim().is_empty()) {
                            Some((t, rest)) => (Some(t.trim().to_string()), Some(rest.trim().to_string())),
                            None => (Some(s.to_string()), None),
                        }
                    }
                    (None, None) => (None, None),
                };
                unsupported_content(ptype, category, final_title, final_summary, native_url)
            }
        }
    };

    // Ensure mentions from gateway metadata that were not already embedded in text still mark mentions_self.
    let explicit_self_mention = msg.mentions.iter().any(|m| m.user == self_id);
    let mentions_self = content.mentions_self() || explicit_self_mention;

    // If recalled and content is somehow empty, synthesize a clean tombstone content.
    if content.validate().is_err() {
        content = MessageContent::plain(if msg.recalled { "Message recalled" } else { "Feishu message" });
    }
    (content, mentions_self)
}

fn append_embedded_attachments(blocks: &mut Vec<ContentBlock>, c: &Content) {
    let mut seen = Vec::new();
    for att in &c.attachments {
        if let Some(mapped) = map_gw_attachment(att)
            && !seen.contains(&mapped.asset_id)
        {
            seen.push(mapped.asset_id.clone());
            blocks.push(ContentBlock::Attachment { attachment: mapped });
        }
    }
    if let Some(media) = c.media.as_deref().map(str::trim).filter(|s| is_safe_media_segment(s)) {
        let asset_id = AssetId::from(media);
        if !seen.contains(&asset_id) {
            let kind =
                if c.kind.eq_ignore_ascii_case("post") { MediaKind::Image } else { media_kind_from_str(&c.kind) };
            blocks.push(ContentBlock::Attachment {
                attachment: AttachmentRef {
                    asset_id,
                    kind,
                    downloadable: true,
                    name: c.name.clone(),
                    mime: c.mime.clone(),
                    size_bytes: c.size,
                    width: c.width,
                    height: c.height,
                    duration_ms: None,
                    is_voice_note: false,
                    transcript: None,
                    caption: None,
                },
            });
        }
    }
}

pub(crate) fn map_gw_attachment(a: &GwAttachment) -> Option<AttachmentRef> {
    let media = a.media.trim();
    if !is_safe_media_segment(media) {
        return None;
    }
    Some(AttachmentRef {
        asset_id: AssetId::from(media),
        kind: media_kind_from_str(&a.kind),
        downloadable: true,
        name: a.name.clone(),
        mime: a.mime.clone(),
        size_bytes: a.size,
        width: a.width,
        height: a.height,
        duration_ms: None,
        is_voice_note: false,
        transcript: None,
        caption: None,
    })
}

fn content_primary_attachment(c: &Content, kind: MediaKind) -> Option<AttachmentRef> {
    let media = c.media.as_deref().map(str::trim).filter(|s| is_safe_media_segment(s))?;
    Some(AttachmentRef {
        asset_id: AssetId::from(media),
        kind,
        downloadable: true,
        name: c.name.clone(),
        mime: c.mime.clone(),
        size_bytes: c.size,
        width: c.width,
        height: c.height,
        duration_ms: None,
        is_voice_note: false,
        transcript: None,
        caption: None,
    })
}

fn media_kind_from_str(s: &str) -> MediaKind {
    match s.trim().to_ascii_lowercase().as_str() {
        "image" | "img" => MediaKind::Image,
        "audio" | "voice" => MediaKind::Audio,
        "video" | "media" => MediaKind::Video,
        "sticker" => MediaKind::Sticker,
        _ => MediaKind::File,
    }
}

pub(crate) fn is_forbidden_placeholder(s: &str) -> bool {
    let t = s.trim();
    t.eq_ignore_ascii_case("[system message]")
        || t.eq_ignore_ascii_case("[unknown]")
        || t.eq_ignore_ascii_case("[unsupported message]")
        || t.eq_ignore_ascii_case("[unsupported]")
}

pub(crate) fn unsupported_content(
    platform_type: &str,
    category: UnsupportedCategory,
    title: Option<String>,
    summary: Option<String>,
    native_url: Option<String>,
) -> MessageContent {
    let clean_type = platform_type.trim();
    let ptype = if clean_type.is_empty() { "feishu_item" } else { clean_type };
    let final_summary = if title.is_none() && summary.is_none() && native_url.is_none() {
        Some(format!("Feishu {ptype} message"))
    } else {
        summary
    };
    MessageContent::unsupported(UnsupportedBlock {
        platform_type: ptype.to_string(),
        category,
        title,
        summary: final_summary,
        native_url,
    })
}

fn ensure_non_empty_blocks(
    blocks: Vec<ContentBlock>,
    raw_text: &str,
    mentions: &[Mention],
    self_id: &str,
) -> Vec<ContentBlock> {
    if !blocks.is_empty() {
        return blocks;
    }
    let inlines = parse_inlines_with_mentions(raw_text, mentions, self_id);
    if inlines.is_empty() { Vec::new() } else { vec![ContentBlock::Paragraph { inlines }] }
}

/// Parses Markdown-formatted Feishu text/post into `channel.v2` Layer-1 [`ContentBlock`]s.
pub(crate) fn parse_markdown_blocks(input: &str, mentions: &[Mention], self_id: &str) -> Vec<ContentBlock> {
    let mut blocks = Vec::new();
    let lines: Vec<&str> = input.lines().collect();
    let mut i = 0usize;

    while i < lines.len() {
        let line = lines[i];
        let trimmed = line.trim();
        if trimmed.is_empty() {
            i += 1;
            continue;
        }
        // Fenced code block.
        if let Some(fence_rest) = trimmed.strip_prefix("```") {
            let lang = fence_rest.trim();
            let language = (!lang.is_empty()).then(|| lang.to_string());
            i += 1;
            let mut code_lines = Vec::new();
            while i < lines.len() && !lines[i].trim().starts_with("```") {
                code_lines.push(lines[i]);
                i += 1;
            }
            if i < lines.len() {
                i += 1;
            }
            blocks.push(ContentBlock::CodeBlock { language, code: code_lines.join("\n") });
            continue;
        }
        // Divider (`---`, `***`, `___`).
        if is_md_divider(trimmed) {
            blocks.push(ContentBlock::Divider);
            i += 1;
            continue;
        }
        // Heading (`# `..`###### `).
        if let Some((level, heading_text)) = parse_heading_line(trimmed) {
            blocks.push(ContentBlock::Heading {
                level,
                inlines: parse_inlines_with_mentions(heading_text, mentions, self_id),
            });
            i += 1;
            continue;
        }
        // Block quote.
        if trimmed.starts_with("> ") || trimmed == ">" {
            let mut quote_lines = Vec::new();
            while i < lines.len() {
                let t = lines[i].trim();
                if let Some(rest) = t.strip_prefix("> ") {
                    quote_lines.push(rest);
                } else if t == ">" {
                    quote_lines.push("");
                } else {
                    break;
                }
                i += 1;
            }
            let inner = parse_markdown_blocks(&quote_lines.join("\n"), mentions, self_id);
            if !inner.is_empty() {
                blocks.push(ContentBlock::BlockQuote { blocks: inner });
            }
            continue;
        }
        // Unordered list.
        if trimmed.starts_with("- ") || trimmed.starts_with("* ") || trimmed.starts_with("+ ") {
            let mut items = Vec::new();
            while i < lines.len() {
                let t = lines[i].trim();
                if let Some(rest) =
                    t.strip_prefix("- ").or_else(|| t.strip_prefix("* ")).or_else(|| t.strip_prefix("+ "))
                {
                    items.push(vec![ContentBlock::Paragraph {
                        inlines: parse_inlines_with_mentions(rest, mentions, self_id),
                    }]);
                    i += 1;
                } else {
                    break;
                }
            }
            blocks.push(ContentBlock::List { ordered: false, start: 1, items });
            continue;
        }
        // Ordered list.
        if let Some((start, first_item)) = parse_ordered_list_line(trimmed) {
            let mut items = vec![vec![ContentBlock::Paragraph {
                inlines: parse_inlines_with_mentions(first_item, mentions, self_id),
            }]];
            i += 1;
            while i < lines.len() {
                if let Some((_, rest)) = parse_ordered_list_line(lines[i].trim()) {
                    items.push(vec![ContentBlock::Paragraph {
                        inlines: parse_inlines_with_mentions(rest, mentions, self_id),
                    }]);
                    i += 1;
                } else {
                    break;
                }
            }
            blocks.push(ContentBlock::List { ordered: true, start, items });
            continue;
        }
        // Regular paragraph (consume contiguous plain lines until blank or block starter).
        let mut para_lines = vec![line];
        i += 1;
        while i < lines.len() {
            let t = lines[i].trim();
            if t.is_empty()
                || t.starts_with("```")
                || is_md_divider(t)
                || parse_heading_line(t).is_some()
                || t.starts_with("> ")
                || t.starts_with("- ")
                || t.starts_with("* ")
                || t.starts_with("+ ")
                || parse_ordered_list_line(t).is_some()
            {
                break;
            }
            para_lines.push(lines[i]);
            i += 1;
        }
        let mut inlines = Vec::new();
        for (idx, pl) in para_lines.iter().enumerate() {
            if idx > 0 {
                inlines.push(InlineNode::LineBreak);
            }
            inlines.extend(parse_inlines_with_mentions(pl, mentions, self_id));
        }
        if !inlines.is_empty() {
            blocks.push(ContentBlock::Paragraph { inlines });
        }
    }
    blocks
}

fn is_md_divider(trimmed: &str) -> bool {
    let bytes = trimmed.as_bytes();
    bytes.len() >= 3 && matches!(bytes[0], b'-' | b'*' | b'_') && bytes.iter().all(|&b| b == bytes[0])
}

fn parse_heading_line(trimmed: &str) -> Option<(u8, &str)> {
    let hashes = trimmed.bytes().take_while(|&b| b == b'#').count();
    if !(1..=6).contains(&hashes) {
        return None;
    }
    let rest = trimmed[hashes..].strip_prefix(' ')?;
    Some((hashes as u8, rest.trim()))
}

fn parse_ordered_list_line(trimmed: &str) -> Option<(u32, &str)> {
    let dot = trimmed.find(". ")?;
    let num: u32 = trimmed[..dot].parse().ok()?;
    Some((num, trimmed[dot + 2..].trim()))
}

/// Resolves Feishu `<at user_id="...">Label</at>` tags, `@_user_N` placeholders, `@Name` mentions,
/// and inline Markdown formatting (`**bold**`, `*italic*`, `~~strike~~`, `` `code` ``, `[text](url)`).
pub(crate) fn parse_inlines_with_mentions(text: &str, mentions: &[Mention], self_id: &str) -> Vec<InlineNode> {
    let mut by_key: HashMap<String, &Mention> = HashMap::new();
    let mut by_user: HashMap<&str, &Mention> = HashMap::new();
    let mut by_name: HashMap<String, &Mention> = HashMap::new();
    for (idx, m) in mentions.iter().enumerate() {
        by_user.insert(m.user.as_str(), m);
        by_key.insert(format!("@_user_{}", idx + 1), m);
        if let Some(name) = m.name.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            by_name.insert(format!("@{name}"), m);
        }
    }

    let mut out = Vec::new();
    let mut buf = String::new();
    let bytes = text.as_bytes();
    let mut i = 0usize;

    let flush_buf = |buf: &mut String, out: &mut Vec<InlineNode>| {
        if !buf.is_empty() {
            out.push(InlineNode::text(std::mem::take(buf)));
        }
    };

    while i < bytes.len() {
        // 1. Feishu raw `<at user_id="...">label</at>` tag.
        if text[i..].starts_with("<at ")
            && let Some(gt) = text[i..].find('>')
        {
            let tag_head = &text[i..i + gt + 1];
            let after_head = i + gt + 1;
            let (end_pos, inner_label) = if let Some(close) = text[after_head..].find("</at>") {
                (after_head + close + "</at>".len(), Some(text[after_head..after_head + close].trim()))
            } else {
                (after_head, None)
            };
            let uid =
                extract_xml_attr(tag_head, "user_id").or_else(|| extract_xml_attr(tag_head, "id")).unwrap_or("unknown");
            flush_buf(&mut buf, &mut out);
            out.push(mention_node_from_id(uid, inner_label, by_user.get(uid).copied(), self_id));
            i = end_pos;
            continue;
        }

        // 1b. Markdown angle-bracket autolink `<http://...>` / `<https://...>`.
        if (text[i..].starts_with("<https://") || text[i..].starts_with("<http://"))
            && let Some(gt) = text[i + 1..].find('>')
        {
            let url = &text[i + 1..i + 1 + gt];
            if !url.chars().any(char::is_whitespace) && !url.contains('<') {
                flush_buf(&mut buf, &mut out);
                out.push(InlineNode::link(url, vec![InlineNode::text(url)]));
                i += 1 + gt + 1;
                continue;
            }
        }

        // 2. Feishu `@_user_N` placeholder.
        if text[i..].starts_with("@_user_") {
            let rest = &text[i + 7..];
            let token_len = rest.find(|c: char| !c.is_ascii_alphanumeric() && c != '_').unwrap_or(rest.len());
            let full_key = &text[i..i + 7 + token_len];
            flush_buf(&mut buf, &mut out);
            if let Some(m) = by_key.get(full_key).copied() {
                out.push(mention_node_from_mention(m, self_id));
            } else {
                // Never leak raw `@_user_N` tokens even if gateway omitted the mention entry.
                out.push(InlineNode::text("@user"));
            }
            i += full_key.len();
            continue;
        }

        // 3. Explicit `@Name` or `@all` / `@here` matching a gateway Mention entry.
        if bytes[i] == b'@' {
            if let Some(matched) = match_named_mention(&text[i..], &by_name) {
                let (token_len, m) = matched;
                flush_buf(&mut buf, &mut out);
                out.push(mention_node_from_mention(m, self_id));
                i += token_len;
                continue;
            }
            if text[i..].starts_with("@all") && is_token_boundary(&text[i + 4..]) {
                flush_buf(&mut buf, &mut out);
                out.push(InlineNode::Mention { target: MentionTarget::All });
                i += 4;
                continue;
            }
            if text[i..].starts_with("@here") && is_token_boundary(&text[i + 5..]) {
                flush_buf(&mut buf, &mut out);
                out.push(InlineNode::Mention { target: MentionTarget::Here });
                i += 5;
                continue;
            }
        }

        // 3b. Inline Markdown external image link `![alt](url)`.
        if bytes[i] == b'!'
            && bytes.get(i + 1) == Some(&b'[')
            && let Some((consumed, url, alt_raw)) = parse_inline_link_inner(&text[i + 1..], true)
        {
            flush_buf(&mut buf, &mut out);
            let label = if alt_raw.trim().is_empty() {
                vec![InlineNode::text(url)]
            } else {
                parse_inlines_with_mentions(alt_raw, mentions, self_id)
            };
            out.push(InlineNode::link(url, label));
            i += 1 + consumed;
            continue;
        }

        // 4. Inline Markdown links `[label](url)`.
        if bytes[i] == b'['
            && let Some((consumed, url, label_raw)) = parse_inline_link(&text[i..])
        {
            flush_buf(&mut buf, &mut out);
            out.push(InlineNode::link(url, parse_inlines_with_mentions(label_raw, mentions, self_id)));
            i += consumed;
            continue;
        }

        // 4b. Feishu inline emoji tokens `[Key]` / `[名称]` (including gateway `emotion` elements).
        if bytes[i] == b'['
            && let Some((consumed, emoji)) = crate::emoji::parse_inline_lark_emoji(&text[i..])
        {
            flush_buf(&mut buf, &mut out);
            out.push(InlineNode::Emoji { emoji });
            i += consumed;
            continue;
        }

        // 5. Inline Markdown styles: `***bold+italic***`, `**bold**`, `~~strike~~`, `` `code` ``, `*italic*`.
        if let Some((consumed, flags, inner)) = parse_inline_style(&text[i..]) {
            flush_buf(&mut buf, &mut out);
            let children = if flags.code {
                vec![InlineNode::text(inner)]
            } else {
                parse_inlines_with_mentions(inner, mentions, self_id)
            };
            out.push(InlineNode::styled(flags, children));
            i += consumed;
            continue;
        }

        let ch = text[i..].chars().next().expect("valid utf-8 boundary");
        buf.push(ch);
        i += ch.len_utf8();
    }

    flush_buf(&mut buf, &mut out);
    out
}

fn is_token_boundary(rest: &str) -> bool {
    rest.chars().next().is_none_or(|c| !c.is_ascii_alphanumeric() && c != '_')
}

fn match_named_mention<'a>(slice: &str, by_name: &HashMap<String, &'a Mention>) -> Option<(usize, &'a Mention)> {
    let mut best: Option<(usize, &'a Mention)> = None;
    for (pat, m) in by_name {
        if slice.starts_with(pat.as_str())
            && is_token_boundary(&slice[pat.len()..])
            && best.is_none_or(|(len, _)| pat.len() > len)
        {
            best = Some((pat.len(), *m));
        }
    }
    best
}

fn extract_xml_attr<'a>(tag: &'a str, attr: &str) -> Option<&'a str> {
    for quote in ['"', '\''] {
        let needle = format!("{attr}={quote}");
        if let Some(pos) = tag.find(&needle) {
            let start = pos + needle.len();
            if let Some(end) = tag[start..].find(quote) {
                let val = tag[start..start + end].trim();
                if !val.is_empty() {
                    return Some(val);
                }
            }
        }
    }
    None
}

fn mention_node_from_mention(m: &Mention, self_id: &str) -> InlineNode {
    mention_node_from_id(&m.user, m.name.as_deref(), Some(m), self_id)
}

fn mention_node_from_id(uid: &str, label: Option<&str>, m: Option<&Mention>, self_id: &str) -> InlineNode {
    let trimmed = uid.trim();
    if trimmed.eq_ignore_ascii_case("all") {
        return InlineNode::Mention { target: MentionTarget::All };
    }
    if trimmed.eq_ignore_ascii_case("here") {
        return InlineNode::Mention { target: MentionTarget::Here };
    }
    let resolved_name = label
        .or_else(|| m.and_then(|entry| entry.name.as_deref()))
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(trimmed);
    let id = if is_valid_opaque_id(trimmed) { trimmed } else { "unknown" };
    let principal = PrincipalRef::human(id, resolved_name);
    InlineNode::mention_user(principal, id == self_id)
}

fn parse_inline_link(slice: &str) -> Option<(usize, &str, &str)> {
    parse_inline_link_inner(slice, false)
}

/// Parses `[label](http(s)://url)` with balanced `[...]` inside the label and balanced `(...)` in the URL.
fn parse_inline_link_inner(slice: &str, allow_empty_label: bool) -> Option<(usize, &str, &str)> {
    let bytes = slice.as_bytes();
    if bytes.first() != Some(&b'[') {
        return None;
    }

    let mut depth = 1usize;
    let mut pos = 1usize;
    let mut close_bracket = None;
    while pos < bytes.len() {
        match bytes[pos] {
            b'\\' => {
                pos += 1;
                if let Some(ch) = slice[pos..].chars().next() {
                    pos += ch.len_utf8();
                }
                continue;
            }
            b'\n' | b'\r' => return None,
            b'[' => depth += 1,
            b']' => {
                depth -= 1;
                if depth == 0 {
                    close_bracket = Some(pos);
                    break;
                }
            }
            _ => {}
        }
        pos += 1;
    }

    let close_bracket = close_bracket?;
    if bytes.get(close_bracket + 1) != Some(&b'(') {
        return None;
    }

    let url_start = close_bracket + 2;
    let mut paren_depth = 1usize;
    let mut close_paren = None;
    for (off, ch) in slice[url_start..].char_indices() {
        if ch.is_ascii_whitespace() || ch.is_ascii_control() {
            return None;
        }
        match ch {
            '(' => paren_depth += 1,
            ')' => {
                paren_depth -= 1;
                if paren_depth == 0 {
                    close_paren = Some(url_start + off);
                    break;
                }
            }
            _ => {}
        }
    }

    let close_paren = close_paren?;
    let label = &slice[1..close_bracket];
    let url = slice[url_start..close_paren].trim();
    if (!allow_empty_label && label.trim().is_empty())
        || url.is_empty()
        || (!url.starts_with("http://") && !url.starts_with("https://"))
    {
        return None;
    }
    Some((close_paren + 1, url, label))
}

fn parse_inline_style(slice: &str) -> Option<(usize, TextStyleFlags, &str)> {
    for (delim, flags) in [
        ("***", TextStyleFlags::NONE.bold().italic()),
        ("**", TextStyleFlags::NONE.bold()),
        ("~~", TextStyleFlags::NONE.strike()),
        ("`", TextStyleFlags::NONE.code()),
        ("*", TextStyleFlags::NONE.italic()),
    ] {
        if let Some(rest) = slice.strip_prefix(delim)
            && !rest.starts_with(' ')
            && let Some(end) = rest.find(delim)
            && end > 0
        {
            let inner = &rest[..end];
            if !inner.ends_with(' ') && !inner.contains('\n') {
                return Some((delim.len() * 2 + end, flags, inner));
            }
        }
    }
    None
}

/// Intermediate unadapted outbound payload produced by [`assemble_outbound_raw`] before
/// post-Markdown adaptation and limit enforcement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawOutbound {
    pub text: String,
    pub has_rich: bool,
    pub mentions: Vec<OutboundMention>,
    pub attachments: Vec<OutboundAttachment>,
    pub degradations: Vec<DegradationCode>,
}

/// Validates a `channel.v2` [`MessageContent`] and assembles raw outbound text/markdown,
/// mentions, attachments, and degradation codes prior to post-Markdown adaptation.
pub fn assemble_outbound_raw(content: &MessageContent) -> Result<RawOutbound, ChannelError> {
    if let Err(v) = content.validate() {
        return Err(ChannelError::invalid_field("content", violation_code(&v)));
    }
    let mut degradations = Vec::new();
    let mut attachments = Vec::new();
    let mut mentions = Vec::new();
    let mut has_rich = false;
    let mut md_parts = Vec::new();

    for block in &content.blocks {
        render_block_markdown(block, &mut md_parts, &mut mentions, &mut attachments, &mut degradations, &mut has_rich);
    }

    let text = if md_parts.is_empty() { content.plain_fallback.clone() } else { md_parts.join("\n\n") };
    Ok(RawOutbound { text, has_rich, mentions, attachments, degradations })
}

/// Enforces `max_text_bytes` and `max_text_chars` against the final outbound payload text.
pub fn check_outbound_limits(text: &str, limits: &ChannelLimits) -> Result<(), ChannelError> {
    let clamped = limits.clamped_to_ceiling();
    if text.len() > clamped.max_text_bytes {
        return Err(ChannelError::limit_exceeded(
            ChannelErrorCode::ContentTooLarge,
            "max_text_bytes",
            clamped.max_text_bytes as u64,
            Some(text.len() as u64),
        ));
    }
    let char_count = text.chars().count();
    if char_count > clamped.max_text_chars as usize {
        return Err(ChannelError::limit_exceeded(
            ChannelErrorCode::ContentTooLarge,
            "max_text_chars",
            u64::from(clamped.max_text_chars),
            Some(char_count as u64),
        ));
    }
    Ok(())
}

/// Validates and renders a `channel.v2` [`MessageContent`] into strict `openlark-protocol`
/// outbound text/markdown, mentions, attachments, and explicit [`DegradationCode`]s.
///
/// Runs the Layer 1 Feishu `post` Markdown adapter before `max_text_bytes` / `max_text_chars`
/// checks so byte/char limits always reflect the final outbound payload.
pub fn render_outbound_content(
    content: &MessageContent,
    limits: &ChannelLimits,
) -> Result<RenderedOutbound, ChannelError> {
    let raw = assemble_outbound_raw(content)?;
    let (adapted, stats) = crate::post_markdown::adapt_post_markdown_with_stats(&raw.text);

    let mut has_rich = raw.has_rich;
    let apply_adapted = raw.has_rich || stats.has_plain_promotion_rewrite();
    if !raw.has_rich && stats.has_plain_promotion_rewrite() {
        has_rich = true;
    }

    let raw_bytes = raw.text.len();
    let (final_text, was_rewritten) = match (apply_adapted, adapted) {
        (true, std::borrow::Cow::Owned(s)) if raw.text.trim().is_empty() || !s.trim().is_empty() => {
            if let Err(err) = check_outbound_limits(&s, limits) {
                // Repeating long table headers on wide tables can push a sendable sub-limit
                // message over max_text_chars / max_text_bytes. Fall back verbatim to raw text so
                // adaptation never turns a sendable message into ContentTooLarge.
                tracing::debug!(
                    raw_bytes,
                    adapted_bytes = s.len(),
                    error = ?err,
                    "post-adapted outbound markdown exceeded channel limits; falling back to raw"
                );
                has_rich = raw.has_rich;
                (raw.text, false)
            } else {
                (s, true)
            }
        }
        (true, std::borrow::Cow::Owned(_)) => {
            // Non-empty input adapted down to whitespace/empty: fall back verbatim so valid
            // messages like `<!-- note -->`, `<div></div>`, or `##   ` are never dropped or
            // rejected as empty_content.
            has_rich = raw.has_rich;
            (raw.text, false)
        }
        _ => (raw.text, false),
    };

    if was_rewritten {
        tracing::debug!(
            tables = stats.tables,
            headings = stats.headings,
            task_items = stats.task_items,
            footnotes = stats.footnotes,
            html_nodes = stats.html_nodes,
            indented_code_blocks = stats.indented_code_blocks,
            images = stats.images,
            email_autolinks = stats.email_autolinks,
            raw_bytes,
            adapted_bytes = final_text.len(),
            "adapted outbound markdown for Feishu post rendering"
        );
    } else {
        check_outbound_limits(&final_text, limits)?;
    }

    let markdown = has_rich.then(|| final_text.clone());
    Ok(RenderedOutbound {
        text: final_text,
        title: None,
        markdown,
        mentions: raw.mentions,
        attachments: raw.attachments,
        degradations: raw.degradations,
    })
}

fn violation_code(v: &steve_channel_api::ContentViolation) -> &'static str {
    use steve_channel_api::ContentViolation;
    match v {
        ContentViolation::EmptyContent => "empty_content",
        ContentViolation::NestingTooDeep { .. } => "nesting_too_deep",
        ContentViolation::TooManyBlocks { .. } => "too_many_blocks",
        ContentViolation::TooManyAttachments { .. } => "too_many_attachments",
        ContentViolation::InvalidHeadingLevel { .. } => "invalid_heading_level",
        ContentViolation::InvalidAttachmentAssetId { .. } => "invalid_attachment_asset_id",
        ContentViolation::UnsupportedMissingPlatformType => "unsupported_missing_platform_type",
        ContentViolation::UnsupportedMissingContext => "unsupported_missing_context",
    }
}

fn push_unique_degradation(list: &mut Vec<DegradationCode>, code: DegradationCode) {
    if !list.contains(&code) {
        list.push(code);
    }
}

fn push_unique_mention(list: &mut Vec<OutboundMention>, user: String) {
    if !list.iter().any(|m| m.user == user) {
        list.push(OutboundMention { user });
    }
}

fn render_block_markdown(
    block: &ContentBlock,
    out: &mut Vec<String>,
    mentions: &mut Vec<OutboundMention>,
    attachments: &mut Vec<OutboundAttachment>,
    degradations: &mut Vec<DegradationCode>,
    has_rich: &mut bool,
) {
    match block {
        ContentBlock::Paragraph { inlines } | ContentBlock::Footer { inlines } => {
            let line = render_inlines_markdown(inlines, mentions, has_rich);
            if !line.is_empty() {
                out.push(line);
            }
        }
        ContentBlock::Heading { level, inlines } => {
            *has_rich = true;
            let prefix = "#".repeat((*level).clamp(1, 6) as usize);
            out.push(format!("{prefix} {}", render_inlines_markdown(inlines, mentions, has_rich)));
        }
        ContentBlock::List { ordered, start, items } => {
            *has_rich = true;
            let mut lines = Vec::new();
            for (idx, item) in items.iter().enumerate() {
                let mut item_parts = Vec::new();
                for sub in item {
                    render_block_markdown(sub, &mut item_parts, mentions, attachments, degradations, has_rich);
                }
                let text = item_parts.join(" ");
                if *ordered {
                    lines.push(format!("{}. {text}", start + idx as u32));
                } else {
                    lines.push(format!("- {text}"));
                }
            }
            if !lines.is_empty() {
                out.push(lines.join("\n"));
            }
        }
        ContentBlock::BlockQuote { blocks } => {
            *has_rich = true;
            let mut inner = Vec::new();
            for sub in blocks {
                render_block_markdown(sub, &mut inner, mentions, attachments, degradations, has_rich);
            }
            let quoted: Vec<String> = inner.join("\n").lines().map(|l| format!("> {l}")).collect();
            if !quoted.is_empty() {
                out.push(quoted.join("\n"));
            }
        }
        ContentBlock::CodeBlock { language, code } => {
            *has_rich = true;
            let lang = language.as_deref().unwrap_or("");
            out.push(format!("```{lang}\n{code}\n```"));
        }
        ContentBlock::Divider => {
            *has_rich = true;
            out.push("---".to_string());
        }
        ContentBlock::Attachment { attachment } => {
            attachments.push(OutboundAttachment {
                asset_id: attachment.asset_id.clone(),
                kind: attachment.kind,
                name: attachment.name.clone(),
            });
            if let Some(caption) = attachment.caption.as_deref().filter(|s| !s.trim().is_empty()) {
                out.push(caption.to_string());
            }
        }
        ContentBlock::Card { card } => {
            *has_rich = true;
            push_unique_degradation(degradations, DegradationCode::CardDegradedToRichText);
            let mut lines = Vec::new();
            if let Some(header) = &card.header {
                lines.push(format!("**{}**", header.title));
                if let Some(sub) = &header.subtitle {
                    lines.push(sub.clone());
                }
            }
            for sub in &card.body {
                render_block_markdown(sub, &mut lines, mentions, attachments, degradations, has_rich);
            }
            for f in &card.fields {
                lines.push(format!("**{}**: {}", f.label, f.value));
            }
            if let Some(footer) = &card.footer {
                lines.push(render_inlines_markdown(footer, mentions, has_rich));
            }
            if !lines.is_empty() {
                out.push(lines.join("\n"));
            }
        }
        ContentBlock::ForwardedBundle { bundle } => {
            let mut lines = Vec::new();
            if let Some(title) = &bundle.title {
                lines.push(format!("**{title}**"));
            }
            for item in &bundle.items {
                lines.push(format!("{}: {}", item.sender.readable_label(), item.content.plain_fallback));
            }
            if !lines.is_empty() {
                out.push(lines.join("\n"));
            }
        }
        ContentBlock::SharedObject { object } => {
            let mut s = object.title.clone();
            if let Some(url) = &object.url {
                s.push(' ');
                s.push_str(url);
            }
            out.push(s);
        }
        ContentBlock::Unsupported { unsupported } => {
            if let Some(text) = unsupported.summary.as_deref().or(unsupported.title.as_deref()) {
                out.push(text.to_string());
            }
        }
    }
}

fn render_inlines_markdown(inlines: &[InlineNode], mentions: &mut Vec<OutboundMention>, has_rich: &mut bool) -> String {
    let mut out = String::new();
    for node in inlines {
        match node {
            InlineNode::Text { text } => out.push_str(text),
            InlineNode::Styled { flags, children } => {
                *has_rich = true;
                let inner = render_inlines_markdown(children, mentions, has_rich);
                let mut wrapped = inner;
                if flags.code {
                    wrapped = format!("`{wrapped}`");
                }
                if flags.strike {
                    wrapped = format!("~~{wrapped}~~");
                }
                if flags.bold && flags.italic {
                    wrapped = format!("***{wrapped}***");
                } else if flags.bold {
                    wrapped = format!("**{wrapped}**");
                } else if flags.italic {
                    wrapped = format!("*{wrapped}*");
                }
                out.push_str(&wrapped);
            }
            InlineNode::Link { url, label } => {
                *has_rich = true;
                let label_text = render_inlines_markdown(label, mentions, has_rich);
                out.push_str(&format!("[{label_text}]({url})"));
            }
            InlineNode::Mention { target } => match target {
                MentionTarget::User { principal, .. } => {
                    if let Some(label) = principal.display_name.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                        out.push('@');
                        out.push_str(label);
                    }
                    if is_valid_opaque_id(principal.id.as_str()) {
                        push_unique_mention(mentions, principal.id.as_str().to_string());
                    }
                }
                MentionTarget::All => {
                    out.push_str("@all");
                    push_unique_mention(mentions, "all".to_string());
                }
                MentionTarget::Here => out.push_str("@here"),
                MentionTarget::Role { label, .. } => {
                    out.push('@');
                    out.push_str(label);
                }
                MentionTarget::Space { label, space_id } => {
                    out.push('#');
                    out.push_str(label.as_deref().unwrap_or(space_id.as_str()));
                }
            },
            InlineNode::Emoji { emoji } => out.push_str(&emoji.plain_display()),
            InlineNode::LineBreak => out.push('\n'),
        }
    }
    out
}

/// Attaches strict `openlark-protocol::types::Content` (`content`) and optional `mentions` to
/// `messages.send`, `messages.reply`, or `messages.edit` RPC params.
///
/// - When `allow_media` is `true` and `rendered.attachments` is non-empty, emits `Content::Image`
///   or `Content::File` without `mentions` (the gateway rejects mentions on image/file messages).
/// - When `rendered.markdown` is present, emits `Content::Post` (`title` optional, `markdown`),
///   which has already been adapted to Feishu post-safe Markdown and checked against limits by
///   [`render_outbound_content`].
/// - Otherwise emits `Content::Text` (`text`).
pub fn attach_outbound_body(params: &mut Map<String, Value>, rendered: &RenderedOutbound, allow_media: bool) {
    if allow_media && let Some(att) = rendered.attachments.first() {
        let content = match att.kind {
            MediaKind::Image => json!({
                "type": "image",
                "ref": att.asset_id.as_str(),
            }),
            _ => {
                let name = att.name.as_deref().map(str::trim).filter(|s| !s.is_empty()).unwrap_or("attachment");
                json!({
                    "type": "file",
                    "ref": att.asset_id.as_str(),
                    "name": name,
                })
            }
        };
        params.insert("content".to_string(), content);
        return;
    }

    if let Some(md) = &rendered.markdown {
        let mut obj = Map::new();
        obj.insert("type".to_string(), json!("post"));
        if let Some(title) = rendered.title.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            obj.insert("title".to_string(), json!(title));
        }
        obj.insert("markdown".to_string(), json!(md));
        params.insert("content".to_string(), Value::Object(obj));
    } else {
        params.insert(
            "content".to_string(),
            json!({
                "type": "text",
                "text": rendered.text,
            }),
        );
    }

    if !rendered.mentions.is_empty() {
        let wire_mentions: Vec<Value> = rendered.mentions.iter().map(|m| json!({ "user": m.user })).collect();
        params.insert("mentions".to_string(), Value::Array(wire_mentions));
    }
}

/// Translates an `openlark-gateway` [`GwError`] into a canonical typed [`ChannelError`].
///
/// Honors real `openlark-protocol::error::ErrorData` (`code`, `retry_after_ms`, `lark_code`,
/// `field`): inspects `lark_code` first (e.g. `230011` withdrawn root message, Lark rate limits),
/// then maps the exact `ErrorCode` enum without transitional aliases.
pub fn map_gw_error(err: GwError, not_found: NotFoundKind, expected_scope: Option<&str>) -> ChannelError {
    match err {
        GwError::Unauthorized => {
            ChannelError::simple(ChannelErrorCode::AuthRevoked, RetryDirective::Never, ErrorScope::Connection)
                .with_platform_raw_code("unauthorized")
        }
        GwError::Down => {
            ChannelError::simple(ChannelErrorCode::UpstreamUnavailable, RetryDirective::Backoff, ErrorScope::Connection)
                .with_platform_raw_code("gateway_down")
        }
        GwError::Timeout => {
            ChannelError::simple(ChannelErrorCode::NetworkTimeout, RetryDirective::Backoff, ErrorScope::Operation)
                .with_platform_raw_code("gateway_timeout")
        }
        GwError::Protocol(reason) => {
            ChannelError::simple(ChannelErrorCode::UpstreamUnavailable, RetryDirective::Backoff, ErrorScope::Connection)
                .with_platform_raw_code(reason)
        }
        GwError::Rpc { code, retry_after_ms, lark_code, field } => {
            if let Some(lc) = lark_code {
                if lc == LARK_CODE_MESSAGE_WITHDRAWN {
                    return ChannelError::simple(
                        ChannelErrorCode::MessageNotFound,
                        RetryDirective::Never,
                        ErrorScope::Operation,
                    )
                    .with_platform_raw_code(lc.to_string());
                }
                if LARK_RATE_LIMIT_CODES.contains(&lc) {
                    return ChannelError::rate_limited(retry_after_ms).with_platform_raw_code(lc.to_string());
                }
            }
            let mapped = match code.as_str() {
                "rate_limited" => ChannelError::rate_limited(retry_after_ms),
                "session" => {
                    ChannelError::simple(ChannelErrorCode::AuthExpired, RetryDirective::Never, ErrorScope::Connection)
                }
                "unauthorized" => {
                    ChannelError::simple(ChannelErrorCode::AuthRevoked, RetryDirective::Never, ErrorScope::Connection)
                }
                "forbidden" => ChannelError::target_forbidden(),
                "scope" => ChannelError::missing_permission(expected_scope.unwrap_or("gateway_scope")),
                "not_found" => {
                    let (c, scope) = match not_found {
                        NotFoundKind::Space => (ChannelErrorCode::SpaceNotFound, ErrorScope::TargetSpace),
                        NotFoundKind::Message => (ChannelErrorCode::MessageNotFound, ErrorScope::Operation),
                        NotFoundKind::Thread => (ChannelErrorCode::ThreadNotFound, ErrorScope::TargetSpace),
                    };
                    ChannelError::simple(c, RetryDirective::Never, scope)
                }
                "conflict" => ChannelError::idempotency_conflict(),
                "sender_changed" => ChannelError::simple(
                    ChannelErrorCode::AccountChanged,
                    RetryDirective::Never,
                    ErrorScope::Connection,
                ),
                "unsupported" => ChannelError::simple(
                    ChannelErrorCode::CapabilityUnsupported,
                    RetryDirective::Never,
                    ErrorScope::Operation,
                ),
                "invalid" => ChannelError::invalid_field(field.as_deref().unwrap_or("params"), "gateway_rejected"),
                "upstream" => ChannelError::simple(
                    ChannelErrorCode::UpstreamUnavailable,
                    RetryDirective::Backoff,
                    ErrorScope::Connection,
                ),
                _ => ChannelError::simple(
                    ChannelErrorCode::UpstreamUnavailable,
                    RetryDirective::Backoff,
                    ErrorScope::Operation,
                ),
            };
            let raw = lark_code.map_or(code, |lc| lc.to_string());
            mapped.with_platform_raw_code(raw)
        }
    }
}

/// Helper to build a deterministic `ActorOrigin` for a sender/actor ID.
pub fn resolve_actor_origin(
    actor_id: &str,
    self_id: &str,
    plugin_idem: Option<IdempotencyKey>,
    is_system: bool,
) -> ActorOrigin {
    if is_system {
        return ActorOrigin::System;
    }
    if actor_id == self_id {
        if let Some(key) = plugin_idem {
            return ActorOrigin::SelfViaPlugin { idempotency_key: Some(key) };
        }
        return ActorOrigin::SelfManual;
    }
    ActorOrigin::Peer
}

#[cfg(test)]
mod tests {
    use steve_channel_api::ErrorDetail;

    use super::*;

    #[test]
    fn realm_sanitizes_and_bounds_tenant_id() {
        assert_eq!(realm("acme_1").as_str(), "lark-acme_1");
        assert_eq!(realm("Acme Corp/1").as_str(), "lark-acme-corp-1");
        assert!(realm(&"a".repeat(200)).as_str().len() <= MAX_REALM_CODE_BYTES);
    }

    #[test]
    fn space_metadata_preserves_openlark_human_and_bot_member_count_semantics() {
        // B2: `openlark-protocol::types::Chat.member_count` is human count excluding bots;
        // `bot_count` is bots; total `SpaceMetadata.member_count` is `human + bot`.
        let chat = Chat {
            id: "c_1".into(),
            oc: Some("oc_1".into()),
            kind: "group".into(),
            name: Some("Engineering".into()),
            external: Some(false),
            member_count: Some(3),
            bot_count: Some(2),
            ..Default::default()
        };
        let meta = space_metadata(&chat);
        assert_eq!(meta.space_id.as_str(), "oc_1");
        assert_eq!(meta.kind, SpaceKind::Group);
        assert_eq!(meta.member_count, Some(5));
        assert_eq!(meta.human_member_count, Some(3));
        assert_eq!(meta.bot_member_count, Some(2));
        assert_eq!(meta.external_boundary, ExternalBoundary::InternalOnly);
        assert_eq!(meta.shared_space_key.as_deref(), Some("oc_1"));

        // When bot_count is omitted, human_member_count and total still reflect Chat.member_count.
        // Missing Chat.name MUST produce empty string "", never numeric gateway id.
        let humans_only = Chat { id: "c_2".into(), kind: "group".into(), member_count: Some(4), ..Default::default() };
        let hmeta = space_metadata(&humans_only);
        assert_eq!(hmeta.space_id.as_str(), "c_2");
        assert_eq!(hmeta.name, "");
        assert_eq!(hmeta.member_count, Some(4));
        assert_eq!(hmeta.human_member_count, Some(4));
        assert_eq!(hmeta.bot_member_count, None);
    }

    #[test]
    fn canonical_space_id_uses_oc_for_groups_and_topics_keeps_numeric_for_dms_and_leaves_blank_names_empty() {
        let valid_group_oc = "oc_a1b2c3d4e5f60718293a4b5c6d7e8f90";
        let valid_topic_oc = "oc_0f1e2d3c4b5a69788796a5b4c3d2e1f0";
        assert!(is_open_chat_id(valid_group_oc));
        assert!(is_open_chat_id(valid_topic_oc));
        for invalid in ["", "oc_", "oc_bad-dash", "7312345678901234567", &format!("oc_{}", "a".repeat(126))] {
            assert!(!is_open_chat_id(invalid), "must reject invalid oc id {invalid:?}");
        }

        let group = Chat {
            id: "7312345678901234567".into(),
            oc: Some(valid_group_oc.into()),
            kind: "group".into(),
            name: None,
            ..Default::default()
        };
        let gmeta = space_metadata(&group);
        assert_eq!(gmeta.space_id.as_str(), valid_group_oc);
        assert_eq!(gmeta.shared_space_key.as_deref(), Some(valid_group_oc));
        assert_eq!(gmeta.kind, SpaceKind::Group);
        assert_eq!(gmeta.name, "");

        let topic = Chat {
            id: "7323456789012345678".into(),
            oc: Some(valid_topic_oc.into()),
            kind: "topic".into(),
            name: Some("   ".into()),
            ..Default::default()
        };
        let tmeta = space_metadata(&topic);
        assert_eq!(tmeta.space_id.as_str(), valid_topic_oc);
        assert_eq!(tmeta.shared_space_key.as_deref(), Some(valid_topic_oc));
        assert_eq!(tmeta.kind, SpaceKind::Forum);
        assert_eq!(tmeta.name, "");

        // 1:1 DMs (`p2p`) ALWAYS keep their numeric gateway id even if `oc` is unexpectedly set.
        let dm = Chat {
            id: "7334567890123456789".into(),
            oc: Some(valid_group_oc.into()),
            kind: "p2p".into(),
            name: Some("Bob".into()),
            ..Default::default()
        };
        let dmeta = space_metadata(&dm);
        assert_eq!(dmeta.space_id.as_str(), "7334567890123456789");
        assert!(dmeta.shared_space_key.is_none());
        assert_eq!(dmeta.kind, SpaceKind::Direct);
        assert_eq!(dmeta.name, "Bob");
    }

    #[test]
    fn inbound_mentions_strip_feishu_raw_tokens_and_set_mentions_self() {
        let msg = Message {
            id: "m1".into(),
            chat: "c1".into(),
            sender: User { id: "u_peer".into(), name: Some("Bob".into()), ..Default::default() },
            created_ms: 1_700_000_000_000,
            content: Content {
                kind: "text".into(),
                text: Some("Hi @_user_1 and <at user_id=\"u_2\">Carol</at>".into()),
                ..Default::default()
            },
            mentions: vec![Mention { user: "u_self".into(), name: Some("Ada".into()) }],
            ..Default::default()
        };
        let (content, mentions_self) = message_content(&msg, "u_self");
        assert!(mentions_self);
        assert!(content.plain_fallback.contains("@Ada"));
        assert!(content.plain_fallback.contains("@Carol"));
        assert!(!content.plain_fallback.contains("@_user_1"));
        assert!(!content.plain_fallback.contains("<at "));
        assert!(content.validate().is_ok());
    }

    #[test]
    fn outbound_mentions_omit_unvalidated_name_field() {
        // S1: Never send client-supplied/unvalidated `Mention.name` so gateway resolves canonical profile name.
        let unnamed = PrincipalRef {
            id: PrincipalId::from("u_7001"),
            kind: PrincipalKind::Human,
            display_name: None,
            name_source: None,
            avatar_url: None,
            avatar_asset_id: None,
            is_external: false,
            cross_app_keys: Vec::new(),
        };
        let content = MessageContent::from_blocks(
            vec![ContentBlock::Paragraph {
                inlines: vec![
                    InlineNode::text("Ping "),
                    InlineNode::mention_user(PrincipalRef::human("u_7002", "Stale Name"), false),
                    InlineNode::text(" and "),
                    InlineNode::mention_user(unnamed, false),
                ],
            }],
            ContentProvenance::default(),
        );
        let rendered = render_outbound_content(&content, &ChannelLimits::default()).unwrap();
        let mut params = Map::new();
        attach_outbound_body(&mut params, &rendered, true);
        assert_eq!(params["mentions"], json!([{ "user": "u_7002" }, { "user": "u_7001" }]));
        assert!(!rendered.text.contains("@u_7001"));
    }

    #[test]
    fn rich_post_preserves_inline_styles_and_embedded_attachments() {
        let msg = Message {
            id: "m2".into(),
            chat: "c1".into(),
            sender: User { id: "u_peer".into(), name: Some("Bob".into()), ..Default::default() },
            created_ms: 1_700_000_000_000,
            content: Content {
                kind: "post".into(),
                title: Some("Release Notes".into()),
                markdown: Some("~~old~~ ***new***".into()),
                attachments: vec![
                    GwAttachment {
                        media: "img_1".into(),
                        kind: "image".into(),
                        name: Some("a.png".into()),
                        ..Default::default()
                    },
                    GwAttachment {
                        media: "img_2".into(),
                        kind: "image".into(),
                        name: Some("b.png".into()),
                        ..Default::default()
                    },
                ],
                ..Default::default()
            },
            ..Default::default()
        };
        let (content, _) = message_content(&msg, "u_self");
        let ids: Vec<&str> = content.attachments().iter().map(|a| a.asset_id.as_str()).collect();
        assert_eq!(ids, vec!["img_1", "img_2"]);
        assert!(content.plain_fallback.contains("~~old~~"));
        assert!(content.plain_fallback.contains("Release Notes"));
        assert!(content.validate().is_ok());
    }

    #[test]
    fn card_extracts_semantic_card_and_unknown_never_uses_placeholders() {
        let card_msg = Message {
            id: "m3".into(),
            chat: "c1".into(),
            sender: User { id: "b1".into(), kind: Some("bot".into()), name: Some("CI".into()), ..Default::default() },
            created_ms: 1_700_000_000_000,
            content: Content {
                kind: "card".into(),
                title: Some("Deploy".into()),
                markdown: Some("Ready for rollout".into()),
                raw: Some(json!({
                    "schema": "2.0",
                    "header": {
                        "title": { "tag": "plain_text", "content": "Deploy" },
                        "subtitle": { "tag": "plain_text", "content": "Prod" },
                        "template": "orange"
                    }
                })),
                schema: Some("2.0".into()),
                ..Default::default()
            },
            ..Default::default()
        };
        let (card_content, _) = message_content(&card_msg, "u_self");
        assert!(card_content.blocks.iter().any(|b| matches!(b, ContentBlock::Card { card } if card.header.as_ref().is_some_and(|h| h.tone == steve_channel_api::CardTone::Warn))));
        assert!(card_content.plain_fallback.contains("Deploy"));

        let unknown_msg = Message {
            id: "m4".into(),
            chat: "c1".into(),
            sender: User { id: "u_peer".into(), ..Default::default() },
            created_ms: 1_700_000_000_000,
            content: Content {
                kind: "other".into(),
                lark_type: Some("hongbao".into()),
                summary: Some("[unsupported]".into()),
                ..Default::default()
            },
            ..Default::default()
        };
        let (unk, _) = message_content(&unknown_msg, "u_self");
        assert!(unk.validate().is_ok());
        assert!(!unk.plain_fallback.contains("[unsupported]"));
        assert!(matches!(unk.provenance.fidelity, ContentFidelity::SummaryOnly));
    }

    #[test]
    fn system_message_classifies_strictly_by_system_type_without_keyword_heuristics() {
        // S2: Classification uses ONLY structured `system_type`, never text substring keywords.
        let renamed = Message {
            id: "m5".into(),
            chat: "c1".into(),
            sender: User { id: "0".into(), kind: Some("system".into()), ..Default::default() },
            created_ms: 1_700_000_000_000,
            content: Content {
                kind: "system".into(),
                text: Some("Ada changed group title".into()),
                system_type: Some(LARK_SYSTEM_TYPE_CHAT_RENAMED),
                ..Default::default()
            },
            ..Default::default()
        };
        assert!(is_system_message(&renamed));
        let notice = system_notice_from_message(&renamed, "u_self", RemoteSpaceId::from("oc_c1"));
        assert_eq!(notice.space_id.as_str(), "oc_c1");
        assert_eq!(notice.notice_kind, SystemNoticeKind::SpaceRenamed);
        assert_eq!(notice.content.plain_fallback, "Ada changed group title");

        assert_eq!(classify_system_notice(Some(LARK_SYSTEM_TYPE_MEMBER_INVITED)), SystemNoticeKind::MemberJoined);
        assert_eq!(classify_system_notice(Some(LARK_SYSTEM_TYPE_CALL_ENDED)), SystemNoticeKind::CallActivity);

        // Natural-language keywords MUST NOT trigger misclassification when `system_type` is unknown or absent.
        let keyword_bait = Message {
            id: "m6".into(),
            chat: "c1".into(),
            sender: User { id: "0".into(), kind: Some("system".into()), ..Default::default() },
            created_ms: 1_700_000_000_000,
            content: Content {
                kind: "system".into(),
                text: Some("Alice invited Bob and renamed call 会议 群公告 置顶 退出".into()),
                system_type: Some(77),
                ..Default::default()
            },
            ..Default::default()
        };
        assert_eq!(
            system_notice_from_message(&keyword_bait, "u_self", RemoteSpaceId::from("oc_c1")).notice_kind,
            SystemNoticeKind::Other
        );
        assert_eq!(classify_system_notice(None), SystemNoticeKind::Other);
    }

    #[test]
    fn classify_tenant_requires_real_corporate_email_and_never_misclassifies_personal() {
        // B5: Real corporate `enterprise_email` yields `Enterprise`.
        let ent = Identity {
            user: User { id: "u1".into(), enterprise_email: Some("ada@acme.example".into()), ..Default::default() },
            tenant_id: "acme".into(),
            tenant_name: Some("Acme Labs".into()),
        };
        let info = classify_tenant(&ent);
        assert_eq!(info.kind, TenantKind::Enterprise);
        assert_eq!(info.tenant_key, Some(RealmId::from("lark-acme")));
        assert_eq!(info.name.as_deref(), Some("Acme Labs"));
        assert_eq!(info.verified_domains, vec!["acme.example".to_string()]);
        assert!(info.validate().is_ok());

        // Personal account with consumer email + tenant name MUST fail closed to `Unknown` (never `Enterprise`).
        let personal = Identity {
            user: User { id: "u2".into(), email: Some("user@gmail.com".into()), ..Default::default() },
            tenant_id: "indiv_99".into(),
            tenant_name: Some("Personal Space".into()),
        };
        let pinfo = classify_tenant(&personal);
        assert_eq!(pinfo.kind, TenantKind::Unknown);
        assert!(pinfo.tenant_key.is_none());
        assert!(pinfo.name.is_none());
        assert!(pinfo.verified_domains.is_empty());
        assert!(pinfo.validate().is_ok());
    }

    #[test]
    fn map_gw_error_handles_real_openlark_protocol_error_codes_and_lark_code() {
        // B3: `upstream` + `lark_code: 230011` -> `MessageNotFound(Never)`.
        let withdrawn = map_gw_error(
            GwError::Rpc { code: "upstream".into(), retry_after_ms: None, lark_code: Some(230_011), field: None },
            NotFoundKind::Space,
            Some("messages.send"),
        );
        assert_eq!(withdrawn.code, ChannelErrorCode::MessageNotFound);
        assert_eq!(withdrawn.retry, RetryDirective::Never);
        assert_eq!(withdrawn.platform_raw_code.as_deref(), Some("230011"));

        // B3: `upstream` + Lark rate limit `lark_code` -> `RateLimited`.
        for lc in LARK_RATE_LIMIT_CODES {
            let rl = map_gw_error(
                GwError::Rpc { code: "upstream".into(), retry_after_ms: Some(1500), lark_code: Some(*lc), field: None },
                NotFoundKind::Message,
                None,
            );
            assert_eq!(rl.code, ChannelErrorCode::RateLimited);
            assert_eq!(rl.retry, RetryDirective::AfterMs { delay_ms: 1500 });
        }

        // B3: `forbidden` -> `TargetForbidden`, `scope` -> `PermissionDenied`, `conflict` -> `IdempotencyConflict`, `unsupported` -> `CapabilityUnsupported`.
        let forbidden = map_gw_error(
            GwError::Rpc { code: "forbidden".into(), retry_after_ms: None, lark_code: None, field: None },
            NotFoundKind::Space,
            Some("messages.send"),
        );
        assert_eq!(forbidden.code, ChannelErrorCode::TargetForbidden);
        assert_eq!(forbidden.retry, RetryDirective::Never);

        let scope = map_gw_error(
            GwError::Rpc { code: "scope".into(), retry_after_ms: None, lark_code: None, field: None },
            NotFoundKind::Space,
            Some("messages.send"),
        );
        assert_eq!(scope.code, ChannelErrorCode::PermissionDenied);
        assert_eq!(scope.detail, ErrorDetail::MissingScope { scope_code: "messages.send".into() });

        let conflict = map_gw_error(
            GwError::Rpc { code: "conflict".into(), retry_after_ms: None, lark_code: None, field: None },
            NotFoundKind::Space,
            None,
        );
        assert_eq!(conflict.code, ChannelErrorCode::IdempotencyConflict);
        assert_eq!(conflict.retry, RetryDirective::Never);

        let unsupported = map_gw_error(
            GwError::Rpc { code: "unsupported".into(), retry_after_ms: None, lark_code: None, field: None },
            NotFoundKind::Space,
            None,
        );
        assert_eq!(unsupported.code, ChannelErrorCode::CapabilityUnsupported);
        assert_eq!(unsupported.retry, RetryDirective::Never);
    }

    #[test]
    fn is_safe_media_segment_rejects_traversal_and_special_url_chars() {
        // S3: Single safe path segment check.
        for bad in ["", ".", "..", "../healthz", "a/b", "a\\b", "a?x=1", "a#frag", "a%2fb", "a b"] {
            assert!(!is_safe_media_segment(bad), "must reject unsafe media segment {bad:?}");
        }
        for good in ["m.71001.72001.abc_1-2", "a.c.chat_1.djJfZ3Jw", "u.i.up_1"] {
            assert!(is_safe_media_segment(good), "must accept safe media segment {good:?}");
        }
    }

    #[test]
    fn im_avatars_v1_maps_direct_urls_and_proxied_asset_refs() {
        // Strict Feishu/Lark public CDN allowlist rejects arbitrary/internal/non-443/app hosts.
        for rejected in [
            "https://evil.example/pixel.png",
            "https://metadata.google.internal/computeMetadata/v1",
            "https://printer.local/a.png",
            "https://127.0.0.1.nip.io/a.png",
            "https://s1-imfile.feishucdn.com:8443/static-resource/v1/v3_1~",
            "https://s1-imfile.feishucdn.com:8080/static-resource/v1/v3_1~",
            "https://tenant.feishu.cn/api/v1/avatar",
            "https://feishucdn.com/static-resource/v1/v3_1~",
            "https://notfeishucdn.com/static-resource/v1/v3_1~",
            "http://s1-imfile.feishucdn.com/static-resource/v1/v3_1~",
            "https://user:pass@s1-imfile.feishucdn.com/static-resource/v1/v3_1~",
        ] {
            assert_eq!(sanitize_avatar_url(Some(rejected)), None, "must reject {rejected}");
        }
        for allowed in [
            "https://s1-imfile.feishucdn.com/static-resource/v1/v3_ada~?image_size=noop",
            "https://pan16-usttp.larksuitecdn.com/static-resource/v1/default-avatar_v3_1~",
            "https://s3-imfile.larkcdn.com/static-resource/v1/v3_1~",
        ] {
            assert_eq!(sanitize_avatar_url(Some(allowed)).as_deref(), Some(allowed), "must allow {allowed}");
        }

        let group = Chat {
            id: "c_grp_1".into(),
            kind: "group".into(),
            name: Some("Eng".into()),
            avatar_url: Some("https://evil.example/blocked.png".into()),
            avatar_key: Some("v2_grp".into()),
            avatar_ref: Some("a.c.c_grp_1.djJfZ3Jw".into()),
            ..Default::default()
        };
        let meta = space_metadata(&group);
        assert!(meta.avatar_url.is_none());
        assert_eq!(meta.avatar_asset_id.as_ref().map(AssetId::as_str), Some("a.c.c_grp_1.djJfZ3Jw"));

        let dm = Chat {
            id: "c_dm_1".into(),
            kind: "p2p".into(),
            name: Some("Ada".into()),
            avatar_url: Some("https://s16-imfile-sg.feishucdn.com/static-resource/v1/v3_ada~".into()),
            avatar_key: Some("v2_ada".into()),
            avatar_ref: Some("a.c.c_dm_1.djJfYWRh".into()),
            ..Default::default()
        };
        let dm_meta = space_metadata(&dm);
        assert_eq!(
            dm_meta.avatar_url.as_deref(),
            Some("https://s16-imfile-sg.feishucdn.com/static-resource/v1/v3_ada~")
        );
        assert_eq!(dm_meta.avatar_asset_id.as_ref().map(AssetId::as_str), Some("a.c.c_dm_1.djJfYWRh"));

        let person = Person {
            user: User {
                id: "u_ada".into(),
                name: Some("Ada".into()),
                avatar_url: Some("https://s1-imfile.feishucdn.com/static-resource/v1/v3_ada_dir~".into()),
                avatar_ref: Some("a.u.u_ada.djJfYWRh".into()),
                ..Default::default()
            },
            ..Default::default()
        };
        let rec = org_person_record(&person, None).expect("org person");
        assert_eq!(
            rec.principal.avatar_url.as_deref(),
            Some("https://s1-imfile.feishucdn.com/static-resource/v1/v3_ada_dir~")
        );
        assert_eq!(rec.principal.avatar_asset_id.as_ref().map(AssetId::as_str), Some("a.u.u_ada.djJfYWRh"));
    }

    #[test]
    fn legacy_lark_type_system_and_unexpanded_system_emit_structured_unsupported_system_notice() {
        // Legacy pre-`system_messages.v1` gateway emits `type: "other", lark_type: "system", summary: "[system message]"`.
        let legacy = Message {
            id: "m_sys_legacy".into(),
            chat: "c1".into(),
            sender: User { id: "0".into(), name: Some("系统消息".into()), ..Default::default() },
            created_ms: 1_700_000_000_000,
            content: Content {
                kind: "other".into(),
                lark_type: Some("system".into()),
                summary: Some("[system message]".into()),
                ..Default::default()
            },
            ..Default::default()
        };
        assert!(is_system_message(&legacy));
        let notice = system_notice_from_message(&legacy, "u_self", RemoteSpaceId::from("oc_c1"));
        assert_eq!(notice.notice_kind, SystemNoticeKind::Other);
        assert!(notice.actor.is_none());
        assert_eq!(notice.content.provenance.fidelity, ContentFidelity::SummaryOnly);
        assert_eq!(notice.content.provenance.platform_type.as_deref(), Some("feishu_system"));
        assert!(notice.content.validate().is_ok());
        assert!(matches!(
            notice.content.blocks.as_slice(),
            [ContentBlock::Unsupported { unsupported }]
                if unsupported.category == UnsupportedCategory::System
                    && unsupported.platform_type == "feishu_system"
                    && unsupported.title.is_none()
        ));

        // Unexpanded `Content::System` with `unknown: true` and `summary: None` emits structured `Unsupported`.
        let unexpanded = Message {
            id: "m_sys_unk".into(),
            chat: "c1".into(),
            sender: User { id: "0".into(), kind: Some("system".into()), ..Default::default() },
            created_ms: 1_700_000_001_000,
            content: Content {
                kind: "system".into(),
                unknown: true,
                system_type: Some(42),
                reason: Some("missing_template".into()),
                ..Default::default()
            },
            ..Default::default()
        };
        assert!(is_system_message(&unexpanded));
        let unk_notice = system_notice_from_message(&unexpanded, "u_self", RemoteSpaceId::from("oc_c1"));
        assert!(unk_notice.content.validate().is_ok());
        assert!(matches!(
            unk_notice.content.blocks.as_slice(),
            [ContentBlock::Unsupported { unsupported }]
                if unsupported.category == UnsupportedCategory::System
                    && unsupported.platform_type == "feishu_system_42"
                    && unsupported.title.is_none()
        ));
    }

    #[test]
    fn system_search_hit_uses_structured_fields_without_treating_omitted_sender_as_system() {
        assert!(is_system_search_hit(Some("0"), None, None, None));
        assert!(is_system_search_hit(Some(" 0 "), None, None, None));
        assert!(is_system_search_hit(Some(""), None, None, None));
        assert!(is_system_search_hit(Some("71001"), Some("SYSTEM"), None, None));
        assert!(is_system_search_hit(None, None, Some("system"), None));
        assert!(is_system_search_hit(None, None, Some("other"), Some("system")));

        // Omitted sender or normal human sender without system markers must NOT be dropped.
        assert!(!is_system_search_hit(None, None, None, None));
        assert!(!is_system_search_hit(Some("ou_user_1"), Some("user"), Some("text"), None));
    }

    #[test]
    fn quote_chain_root_is_mapped_without_native_thread_id() {
        // Plain group quote reply: gateway provides `root` + `parent` and omits `thread`.
        let quote = Message {
            id: "7100000000000000003".into(),
            chat: "6900000000000000001".into(),
            root: Some("7100000000000000001".into()),
            thread: None,
            parent: Some("7100000000000000002".into()),
            sender: User { id: "7000000000000000001".into(), kind: Some("user".into()), ..Default::default() },
            created_ms: 1_730_000_000_000,
            content: Content { kind: "text".into(), text: Some("quoted".into()), ..Default::default() },
            ..Default::default()
        };
        let ev =
            message_created(&quote, "7000000000000000099", ActorOrigin::Peer, false, RemoteSpaceId::from("oc_group_1"));
        assert_eq!(ev.thread_id, None);
        assert_eq!(
            ev.root_locator.as_ref().and_then(|l| l.source_id.as_ref()).map(|s| s.as_str()),
            Some("7100000000000000001")
        );
        assert_eq!(
            ev.reply_to.as_ref().and_then(|l| l.source_id.as_ref()).map(|s| s.as_str()),
            Some("7100000000000000002")
        );

        // Native topic/thread reply: gateway provides both `root` and `thread`.
        let thread_reply = Message {
            id: "7100000000000000012".into(),
            chat: "6900000000000000002".into(),
            root: Some("7100000000000000010".into()),
            thread: Some("7100000000000000010".into()),
            parent: Some("7100000000000000011".into()),
            sender: User { id: "7000000000000000001".into(), kind: Some("user".into()), ..Default::default() },
            created_ms: 1_730_000_000_100,
            content: Content { kind: "text".into(), text: Some("topic reply".into()), ..Default::default() },
            ..Default::default()
        };
        let ev_thread = message_created(
            &thread_reply,
            "7000000000000000099",
            ActorOrigin::Peer,
            false,
            RemoteSpaceId::from("oc_topic_1"),
        );
        assert_eq!(ev_thread.thread_id.as_ref().map(|t| t.as_str()), Some("7100000000000000010"));
        assert_eq!(
            ev_thread.root_locator.as_ref().and_then(|l| l.source_id.as_ref()).map(|s| s.as_str()),
            Some("7100000000000000010")
        );
        assert_eq!(
            ev_thread.reply_to.as_ref().and_then(|l| l.source_id.as_ref()).map(|s| s.as_str()),
            Some("7100000000000000011")
        );

        // Native thread entity id without `root` populates `thread_id` without fabricating `root_locator`.
        let distinct_thread_only = Message {
            id: "7100000000000000022".into(),
            chat: "6900000000000000002".into(),
            root: None,
            thread: Some("t_7100000000000000020".into()),
            parent: None,
            sender: User { id: "7000000000000000001".into(), kind: Some("user".into()), ..Default::default() },
            created_ms: 1_730_000_000_200,
            content: Content { kind: "text".into(), text: Some("thread echo".into()), ..Default::default() },
            ..Default::default()
        };
        let ev_distinct = message_created(
            &distinct_thread_only,
            "7000000000000000099",
            ActorOrigin::Peer,
            false,
            RemoteSpaceId::from("oc_topic_1"),
        );
        assert_eq!(ev_distinct.thread_id.as_ref().map(|t| t.as_str()), Some("t_7100000000000000020"));
        assert_eq!(ev_distinct.root_locator, None);

        // `system_notice` also treats `thread` as native-thread-only and ignores `root`-only quotes.
        let quote_notice = Message {
            id: "7100000000000000031".into(),
            chat: "6900000000000000001".into(),
            root: Some("7100000000000000030".into()),
            thread: None,
            sender: User { id: "0".into(), kind: Some("system".into()), ..Default::default() },
            content: Content { kind: "system".into(), text: Some("notice".into()), ..Default::default() },
            ..Default::default()
        };
        assert_eq!(
            system_notice_from_message(&quote_notice, "u_self", RemoteSpaceId::from("oc_group_1")).thread_id,
            None
        );

        let thread_notice = Message { thread: Some("7100000000000000030".into()), ..quote_notice };
        assert_eq!(
            system_notice_from_message(&thread_notice, "u_self", RemoteSpaceId::from("oc_topic_1"))
                .thread_id
                .as_ref()
                .map(|t| t.as_str()),
            Some("7100000000000000030")
        );
    }

    #[test]
    fn parse_markdown_handles_nested_bracket_links_balanced_parens_autolinks_and_lists() {
        let md = concat!(
            "Alert: [[P1][RS] Primary Cluster](https://ops.example.invalid/wiki/Item_(v2)) and [1 [MiniApp]](https://apps.example.invalid/m/1)\n",
            "Broken [outer [ok](https://ops.example.invalid/ok) · <https://docs.example.invalid/ref>\n",
            "Inline ext image: ![chart](https://cdn.example.invalid/c.png) ![](https://cdn.example.invalid/d.png)\n",
            "___\n",
            "+ item alpha\n",
            "+ item beta"
        );
        let blocks = parse_markdown_blocks(md, &[], "u_self");
        assert!(matches!(blocks[0], ContentBlock::Paragraph { .. }));
        let ContentBlock::Paragraph { inlines } = &blocks[0] else { panic!() };
        let links: Vec<(&str, String)> = inlines
            .iter()
            .filter_map(|n| match n {
                InlineNode::Link { url, label } => Some((
                    url.as_str(),
                    label
                        .iter()
                        .filter_map(|l| match l {
                            InlineNode::Text { text } => Some(text.as_str()),
                            _ => None,
                        })
                        .collect::<String>(),
                )),
                _ => None,
            })
            .collect();
        assert_eq!(
            links,
            vec![
                ("https://ops.example.invalid/wiki/Item_(v2)", "[P1][RS] Primary Cluster".to_string()),
                ("https://apps.example.invalid/m/1", "1 [MiniApp]".to_string()),
                ("https://ops.example.invalid/ok", "ok".to_string()),
                ("https://docs.example.invalid/ref", "https://docs.example.invalid/ref".to_string()),
                ("https://cdn.example.invalid/c.png", "chart".to_string()),
                ("https://cdn.example.invalid/d.png", "https://cdn.example.invalid/d.png".to_string()),
            ]
        );
        assert!(matches!(blocks[1], ContentBlock::Divider));
        assert!(matches!(&blocks[2], ContentBlock::List { ordered: false, items, .. } if items.len() == 2));
    }

    #[test]
    fn inline_emoji_tokens_map_to_unicode_without_breaking_code_links_or_tags() {
        let single = parse_inlines_with_mentions("[FullMoonFace]", &[], "u_self");
        assert_eq!(single, vec![InlineNode::Emoji { emoji: steve_channel_api::EmojiRef::unicode("🌝") }]);

        let mixed = parse_markdown_blocks(
            "Nice work [FullMoonFace] [赞] `[FullMoonFace]` [card] [LGTM] [OK] [FullMoonFace](https://example.invalid/moon)\n```\n[FullMoonFace]\n```",
            &[],
            "u_self",
        );
        assert_eq!(mixed.len(), 2);
        let ContentBlock::Paragraph { inlines } = &mixed[0] else { panic!("expected paragraph") };
        assert!(inlines.contains(&InlineNode::Emoji { emoji: steve_channel_api::EmojiRef::unicode("🌝") }));
        assert!(inlines.contains(&InlineNode::Emoji { emoji: steve_channel_api::EmojiRef::unicode("👍") }));
        assert!(
            inlines
                .contains(&InlineNode::styled(TextStyleFlags::NONE.code(), vec![InlineNode::text("[FullMoonFace]")]))
        );
        assert!(
            inlines.iter().any(|n| matches!(n, InlineNode::Link { url, .. } if url == "https://example.invalid/moon"))
        );
        let rendered_plain = MessageContent::from_blocks(
            vec![ContentBlock::Paragraph { inlines: inlines.clone() }],
            ContentProvenance { fidelity: ContentFidelity::Full, native_url: None, platform_type: None },
        )
        .plain_fallback;
        assert!(rendered_plain.contains("🌝"));
        assert!(rendered_plain.contains("👍"));
        assert!(rendered_plain.contains("[card]"));
        assert!(rendered_plain.contains("[LGTM]"));
        assert!(rendered_plain.contains("[OK]"));
        assert!(matches!(&mixed[1], ContentBlock::CodeBlock { code, .. } if code == "[FullMoonFace]"));

        // Card-v2 nested-bracket links compose cleanly with fidelity-0217 inline emoji tokens.
        let nested_link =
            parse_inlines_with_mentions("[[Tag] [FullMoonFace]](https://example.invalid/x)", &[], "u_self");
        assert_eq!(
            nested_link,
            vec![InlineNode::link(
                "https://example.invalid/x",
                vec![
                    InlineNode::text("[Tag] "),
                    InlineNode::Emoji { emoji: steve_channel_api::EmojiRef::unicode("🌝") },
                ],
            )]
        );
    }

    #[test]
    fn enrich_self_principal_keys_matches_strict_id_without_duplicating_or_leaking_to_peers() {
        let union_key = IdentityKey::new(IdentityKeyKind::UnionId, "on_self_100");
        let email_key = IdentityKey::new(IdentityKeyKind::Email, "ada@acme.example");
        let self_ref = PrincipalRef::human("u_self_100", "Ada")
            .with_cross_app_key(union_key.clone())
            .with_cross_app_key(email_key.clone());

        // Same structural id: copies missing UnionId while deduplicating existing Email.
        let mut mine = PrincipalRef::human("u_self_100", "Ada").with_cross_app_key(email_key.clone());
        enrich_self_principal_keys(&mut mine, &self_ref);
        assert_eq!(mine.cross_app_keys, vec![email_key.clone(), union_key.clone()]);

        // Different id sharing identical display_name ("Ada"): never enriched.
        let mut peer_same_name = PrincipalRef::human("u_peer_200", "Ada");
        enrich_self_principal_keys(&mut peer_same_name, &self_ref);
        assert!(peer_same_name.cross_app_keys.is_empty());

        // Empty or `"unknown"` id: never enriched even against matching placeholder id.
        let mut unknown = PrincipalRef::human("unknown", "Ada");
        let unknown_self = PrincipalRef::human("unknown", "Ada").with_cross_app_key(union_key);
        enrich_self_principal_keys(&mut unknown, &unknown_self);
        assert!(unknown.cross_app_keys.is_empty());
    }

    #[test]
    fn outbound_post_adapts_tables_and_headings_without_and_with_mentions() {
        let rich_no_mention = MessageContent::from_blocks(
            vec![
                ContentBlock::Heading { level: 2, inlines: vec![InlineNode::text("发布结果")] },
                ContentBlock::Paragraph {
                    inlines: vec![InlineNode::text("| 模块 | 状态 |\n|---|---|\n| openlark | **通过** |")],
                },
            ],
            ContentProvenance::default(),
        );
        let rendered_no_at = render_outbound_content(&rich_no_mention, &ChannelLimits::default()).unwrap();
        assert_eq!(rendered_no_at.markdown.as_deref(), Some("**发布结果**\n\n- 模块：openlark；状态：**通过**"));
        let mut params_no_at = Map::new();
        attach_outbound_body(&mut params_no_at, &rendered_no_at, true);
        assert_eq!(params_no_at["content"]["type"], "post");
        assert!(params_no_at.get("mentions").is_none());

        let with_mention = MessageContent::from_blocks(
            vec![
                ContentBlock::Heading {
                    level: 1,
                    inlines: vec![
                        InlineNode::text("请确认 "),
                        InlineNode::mention_user(PrincipalRef::human("71001", "Alice"), false),
                    ],
                },
                ContentBlock::Paragraph {
                    inlines: vec![InlineNode::text("| 负责 | 任务 |\n|---|---|\n| @Alice | 回归 |")],
                },
            ],
            ContentProvenance::default(),
        );
        let rendered_at = render_outbound_content(&with_mention, &ChannelLimits::default()).unwrap();
        assert_eq!(rendered_at.markdown.as_deref(), Some("**请确认 @Alice**\n\n- 负责：@Alice；任务：回归"));
        let mut params_at = Map::new();
        attach_outbound_body(&mut params_at, &rendered_at, true);
        assert_eq!(params_at["content"]["type"], "post");
        assert_eq!(params_at["mentions"], json!([{ "user": "71001" }]));
    }

    #[test]
    fn outbound_pure_table_paragraph_promotes_to_post_while_plain_indented_text_stays_text() {
        let pure_table = MessageContent::from_blocks(
            vec![ContentBlock::Paragraph {
                inlines: vec![
                    InlineNode::mention_user(PrincipalRef::human("71002", "Bob"), false),
                    InlineNode::text("\n\n| A | B |\n|---|---|\n| 1 | 2 |"),
                ],
            }],
            ContentProvenance::default(),
        );
        let rendered = render_outbound_content(&pure_table, &ChannelLimits::default()).unwrap();
        assert_eq!(rendered.markdown.as_deref(), Some("@Bob\n\n- A：1；B：2"));
        let mut params = Map::new();
        attach_outbound_body(&mut params, &rendered, true);
        assert_eq!(params["content"]["type"], "post");
        assert_eq!(params["mentions"], json!([{ "user": "71002" }]));

        let indented_plain = MessageContent::plain("    plain log line 1\n    plain log line 2");
        let rendered_plain = render_outbound_content(&indented_plain, &ChannelLimits::default()).unwrap();
        assert!(rendered_plain.markdown.is_none());
        assert_eq!(rendered_plain.text, "    plain log line 1\n    plain log line 2");
        let mut plain_params = Map::new();
        attach_outbound_body(&mut plain_params, &rendered_plain, true);
        assert_eq!(plain_params["content"]["type"], "text");
    }

    #[test]
    fn outbound_limits_apply_to_post_adapted_output_and_reject_empty_result() {
        // Table expands when repeating headers: raw bytes (fit inside 55) succeed verbatim when
        // post-adapted output exceeds tight_bytes, instead of turning sendable raw text into ContentTooLarge.
        let expanding = MessageContent::plain("| ColumnHeaderA | ColumnHeaderB |\n|---|---|\n| 1 | 2 |\n| 3 | 4 |");
        let raw = assemble_outbound_raw(&expanding).unwrap();
        let adapted_len = crate::post_markdown::adapt_post_markdown(&raw.text).len();
        assert!(raw.text.len() < adapted_len);
        let tight_bytes = ChannelLimits { max_text_bytes: adapted_len - 1, ..Default::default() };
        let rendered = render_outbound_content(&expanding, &tight_bytes).unwrap();
        assert_eq!(rendered.text, raw.text);
        assert_eq!(rendered.markdown, None);

        // When the raw text itself exceeds max_text_bytes, ContentTooLarge still fires against raw.
        let too_tight_bytes = ChannelLimits { max_text_bytes: raw.text.len() - 1, ..Default::default() };
        let err = render_outbound_content(&expanding, &too_tight_bytes).unwrap_err();
        assert_eq!(err.code, ChannelErrorCode::ContentTooLarge);
        assert_eq!(
            err.detail,
            ErrorDetail::LimitExceeded {
                limit_name: "max_text_bytes".into(),
                max_value: (raw.text.len() - 1) as u64,
                actual_value: Some(raw.text.len() as u64),
            }
        );

        // CJK chars check: adapted char count exceeds tight max_text_chars while raw fits -> verbatim fallback.
        let cjk_two_rows = MessageContent::plain(
            "| 长期运行监控指标名称甲 | 状态 |\n|---|---|\n| 壹 | 贰 |\n| 参 | 肆 |\n| 伍 | 陆 |\n| 柒 | 捌 |\n| 玖 | 拾 |",
        );
        let raw_cjk2 = assemble_outbound_raw(&cjk_two_rows).unwrap();
        let raw_chars2 = raw_cjk2.text.chars().count();
        let adapted_cjk2 = crate::post_markdown::adapt_post_markdown(&raw_cjk2.text);
        let adapted_chars2 = adapted_cjk2.chars().count();
        assert!(adapted_chars2 > raw_chars2);
        let tight_chars = ChannelLimits {
            max_text_chars: (adapted_chars2 - 1) as u32,
            max_text_bytes: adapted_cjk2.len() + 100,
            ..Default::default()
        };
        let cjk_fallback = render_outbound_content(&cjk_two_rows, &tight_chars).unwrap();
        assert_eq!(cjk_fallback.text, raw_cjk2.text);
        assert_eq!(cjk_fallback.markdown, None);

        let too_tight_chars = ChannelLimits {
            max_text_chars: (raw_chars2 - 1) as u32,
            max_text_bytes: adapted_cjk2.len() + 100,
            ..Default::default()
        };
        let err_chars = render_outbound_content(&cjk_two_rows, &too_tight_chars).unwrap_err();
        assert_eq!(err_chars.code, ChannelErrorCode::ContentTooLarge);
        assert_eq!(
            err_chars.detail,
            ErrorDetail::LimitExceeded {
                limit_name: "max_text_chars".into(),
                max_value: (raw_chars2 - 1) as u64,
                actual_value: Some(raw_chars2 as u64),
            }
        );

        // Wide separator dashes shrink below limit after adaptation and succeed.
        let wide_dashes =
            MessageContent::plain(format!("| A | B |\n|{}|{}|\n| 1 | 2 |", "-".repeat(40), "-".repeat(40)));
        let shrunk_limits = ChannelLimits { max_text_bytes: 25, max_text_chars: 25, ..Default::default() };
        let ok = render_outbound_content(&wide_dashes, &shrunk_limits).unwrap();
        assert_eq!(ok.markdown.as_deref(), Some("- A：1；B：2"));

        // Empty-cell table adapts to empty string and falls back to raw plain text verbatim.
        let empty_cells_table = MessageContent::plain("|   |   |\n|---|---|");
        let fallback = render_outbound_content(&empty_cells_table, &ChannelLimits::default()).unwrap();
        assert_eq!(fallback.text, "|   |   |\n|---|---|");
        assert_eq!(fallback.markdown, None);
    }

    #[test]
    fn sub_4k_wide_table_falls_back_to_raw_when_adapted_exceeds_default_limits() {
        const COLS: usize = 20;
        const ROWS: usize = 22;
        let mut table = String::from("|");
        for c in 0..COLS {
            table.push_str(&format!(" Col{c:02}_LongMonitorMetricHeaderX |"));
        }
        table.push_str("\n|");
        for _ in 0..COLS {
            table.push_str("---|");
        }
        for _ in 0..ROWS {
            table.push_str("\n|");
            for _ in 0..COLS {
                table.push_str(" 1 |");
            }
        }

        let plain = MessageContent::plain(&table);
        let raw_plain = assemble_outbound_raw(&plain).unwrap();
        assert!(
            raw_plain.text.chars().count() < 4_000,
            "expected raw chars < 4000, got {}",
            raw_plain.text.chars().count()
        );
        let adapted_plain = crate::post_markdown::adapt_post_markdown(&raw_plain.text);
        assert!(
            adapted_plain.chars().count() > 12_000,
            "expected adapted chars > 12000, got {}",
            adapted_plain.chars().count()
        );

        let default_limits = ChannelLimits::default();
        let plain_out = render_outbound_content(&plain, &default_limits).unwrap();
        assert_eq!(plain_out.text, raw_plain.text);
        assert_eq!(plain_out.markdown, None);

        let rich = MessageContent::from_blocks(
            vec![
                ContentBlock::Paragraph {
                    inlines: vec![InlineNode::styled(
                        TextStyleFlags::NONE.bold(),
                        vec![InlineNode::text("指标汇总：")],
                    )],
                },
                ContentBlock::Paragraph { inlines: vec![InlineNode::text(&table)] },
            ],
            ContentProvenance::default(),
        );
        let raw_rich = assemble_outbound_raw(&rich).unwrap();
        assert!(raw_rich.has_rich);
        assert!(raw_rich.text.chars().count() < 4_000);
        let rich_out = render_outbound_content(&rich, &default_limits).unwrap();
        assert_eq!(rich_out.text, raw_rich.text);
        assert_eq!(rich_out.markdown.as_deref(), Some(raw_rich.text.as_str()));

        let smaller_than_raw = ChannelLimits { max_text_bytes: raw_plain.text.len() - 1, ..Default::default() };
        let err = render_outbound_content(&plain, &smaller_than_raw).unwrap_err();
        assert_eq!(err.code, ChannelErrorCode::ContentTooLarge);
    }

    #[test]
    fn plain_email_and_task_rewrites_do_not_promote_plain_text_to_post() {
        let email_plain = MessageContent::plain("联系 <ops@example.com> 看 foo_bar_baz");
        let email_out = render_outbound_content(&email_plain, &ChannelLimits::default()).unwrap();
        assert_eq!(email_out.text, "联系 <ops@example.com> 看 foo_bar_baz");
        assert_eq!(email_out.markdown, None);

        let task_plain = MessageContent::plain("- [ ] 检查 foo_bar_baz");
        let task_out = render_outbound_content(&task_plain, &ChannelLimits::default()).unwrap();
        assert_eq!(task_out.text, "- [ ] 检查 foo_bar_baz");
        assert_eq!(task_out.markdown, None);
    }

    #[test]
    fn non_empty_input_adapting_to_blank_falls_back_to_raw_text() {
        for raw_case in ["|   |   |\n|---|---|\n", "##   ", "<!-- note -->", "<div></div>"] {
            let content = MessageContent::plain(raw_case);
            let rendered = render_outbound_content(&content, &ChannelLimits::default())
                .unwrap_or_else(|e| panic!("non-empty {raw_case:?} must never fail with empty_content: {e:?}"));
            assert_eq!(rendered.text, raw_case);
            assert_eq!(rendered.markdown, None);
        }

        let blank_rich_heading = MessageContent::from_blocks(
            vec![ContentBlock::Heading { level: 2, inlines: vec![InlineNode::text("   ")] }],
            ContentProvenance::default(),
        );
        let rich_rendered = render_outbound_content(&blank_rich_heading, &ChannelLimits::default())
            .expect("rich blank heading must fall back without empty_content");
        assert!(!rich_rendered.text.is_empty());
        assert_eq!(rich_rendered.markdown.as_deref(), Some(rich_rendered.text.as_str()));

        let standalone_header = MessageContent::plain("| H1 | H2 |\n|---|---|");
        let ok_header = render_outbound_content(&standalone_header, &ChannelLimits::default()).unwrap();
        assert_eq!(ok_header.text, "H1；H2");
        assert_eq!(ok_header.markdown.as_deref(), Some("H1；H2"));

        let standalone_img = MessageContent::plain("<img src=\"https://example.com/a.png\" alt=\"架构图\">");
        let ok_img = render_outbound_content(&standalone_img, &ChannelLimits::default()).unwrap();
        assert_eq!(ok_img.text, "[架构图](https://example.com/a.png)");
        assert_eq!(ok_img.markdown.as_deref(), Some("[架构图](https://example.com/a.png)"));
    }
}
