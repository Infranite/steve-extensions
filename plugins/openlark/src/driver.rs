//! Unified `channel.v2` [`ChannelDriver`] implementation (`OpenLarkDriver`) bridging Steve Hub
//! to `openlark-gateway` over ONE shared WebSocket connection and ONE plugin process.
//!
//! Serves IM (`channel.v2`), Calendar (`calendar.v1`), and read-only multi-domain workplace ops
//! (`workspace_ops.v1`) on the same connection, with honest dynamic capability negotiation,
//! 48h persistent idempotency, G4 echo attribution, bounded backpressure, and upstream revoke.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use futures::StreamExt;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use steve_channel_api::{
    AccountMode, AckBatchReq, ActionId, ActorOrigin, AssetId, AttachmentSpec, AudienceSpec, AuthState, AuthStateEvent,
    CHANNEL_PROFILE_ID, CHANNEL_PROTOCOL_VERSION, CapabilityGapReason, CapabilityKey, CapabilityState, CardSpec,
    ChannelCapabilities, ChannelDriver, ChannelError, ChannelErrorCode, ChannelHello, ChannelLimits, CloseTurnReq,
    ConfigureCapabilitiesReq, DEFAULT_DIRECTORY_PAGE_LIMIT, DEFAULT_MAX_ATTACHMENT_BYTES, DEFAULT_MAX_UNACKED_BATCHES,
    DEFAULT_SPEC_VERSION, DeleteMessageReq, DeleteSpec, DepartmentListPage, DepartmentListReq, DepartmentMembersReq,
    DepartmentRef, DirectoryLookupReq, DirectoryLookupRes, DirectorySearchReq, DirectorySelfContext, DirectorySpec,
    DisconnectReq, DisconnectRes, DriverHealth, EditMessageReq, EditReceipt, EditSpec, ErrorScope, EventId,
    ExpandForwardReq, ForwardedBundle, GapScope, GetMessagesReq, HistoryOrder, HistoryPage, HistoryReq, HistorySpec,
    IdentityKeyKind, InboundBatch, InboundEnvelope, InboundEvent, InteractionAck, InteractionEvent, InteractionId,
    InteractivitySpec, LiveTurnSpec, MAX_DIRECT_REPORTS_SEED, MAX_DIRECTORY_PAGE_LIMIT, MAX_REPORTING_CHAIN_HOPS,
    MEMBER_SCAN_MAX_PAGES_PER_ROUND, MENTION_SCAN_WINDOW_PAGES, MarkReadReq, MediaDownloadReq, MediaKind, MediaPayload,
    MediaUploadReq, MediaUploadRes, MemberListPage, MemberListReq, MessageCreatedEvent, MessageDeletedEvent,
    MessageEditedEvent, MessageLocator, MessageReceipt, MessageSourceId, MissingScopeNotice, NameResolutionSource,
    OpenDirectSpaceReq, OpenTurnReq, OrgMemberProfile, OrgPersonPage, OrgPersonRecord, OutboundTarget, PlatformCode,
    PlatformMessageId, PluginId, PrincipalId, PrincipalKind, PrincipalRef, ProactiveNotifyReq, ProfileCallReq,
    ProfileCallRes, ProfileDecl, ProfileLookupReq, ProfileLookupRes, PromptApprovalReq, PromptHumanInputReq, RawJson,
    ReactionChangedEvent, ReactionId, ReactionOp, ReactionReceipt, ReactionReq, ReactionSpec, RemoteSpaceId,
    ReplyQuoteSpec, RetryDirective, RevokeStatus, RichTextSpec, SearchReq, SendMessageReq, SettleApprovalReq,
    SettleHumanInputReq, SpaceListPage, SpaceListReq, SpaceMetadata, StreamGapEvent, StreamGapReason, SubscribeFrom,
    SubscribeReq, SubscribeRes, SubscriptionId, SyncCursor, TenantInfo, TenantKind, TextStyleFlags, ThreadHistoryReq,
    ThreadId, ThreadModel, ThreadSpec, ThreadTarget, TimestampMs, TurnEventReq, TurnHandle, TurnReceipt, TypingReq,
    UpstreamState, WritePolicy, is_valid_idempotency_key, is_valid_opaque_id,
};
use tokio::sync::{Mutex, Notify, mpsc, watch};

use crate::cards::MAX_ANSWER_RUNES;
use crate::config::Settings;
use crate::connector;
use crate::dedup::{AccountPacer, InboundDedupStore, gateway_idempotency_key};
use crate::emoji;
use crate::gateway::client::GwError;
use crate::gateway::link::{Identity, Link, LinkState, LinkStatus, Session};
use crate::gateway::wire::{
    Change, Chat, ChatListPage, ChatMembersPage, GwOrgDepartment, GwOrgReportLine, GwOrgReports, GwOrgRoot,
    GwPeopleSearchPage, GwPersonCard, HistoryPage as GwHistoryPage, Mention as GwMention, Message as GwMessage, People,
    Subscribed,
};
use crate::idem::{IdemCheck, IdemStore, StoredReceipt};
use crate::live_turn::{
    DEFAULT_STREAM_UPDATE_INTERVAL_MS, INTERACTION_ACK_DEADLINE_MS, LiveTurnManager, PrevalidationVerdict,
};
use crate::map::{self, NotFoundKind};
use crate::name_book::NameBook;

/// Plugin identifier advertised in `ChannelHello.plugin_id`.
pub const PLUGIN_ID: &str = "openlark";

/// Platform metadata code advertised in `ChannelHello.platform_code`.
pub const PLATFORM_CODE: &str = "feishu";

/// Timestamp precision in milliseconds reported to the Hub.
const TIME_PRECISION_MS: u32 = 1;

/// Minimum edit interval advertised when `edit.v1` is available.
const EDIT_MIN_INTERVAL_MS: u32 = 1_000;

/// Feishu recall window (24 hours).
const RECALL_WINDOW_SECS: u64 = 86_400;

/// Maximum retained sequenced events in the in-memory resumable ring buffer.
const MAX_RETAINED_STREAM_EVENTS: usize = 1_024;

/// Bounded buffer between the single gateway socket pump and the driver's feeder loop.
const GATEWAY_CHANGES_CHANNEL_CAP: usize = 128;

/// TTL for cached `SpaceMetadata` entries from `chats.get`.
const SPACE_CACHE_TTL: Duration = Duration::from_secs(15 * 60);

/// Maximum cached `SpaceMetadata` entries.
const SPACE_CACHE_MAX_ENTRIES: usize = 512;

/// Default manual revoke command returned when the connected gateway lacks `cred.v1`.
const MANUAL_REVOKE_COMMAND: &str = "openlark-gateway cred list && openlark-gateway cred revoke <cred_id>";

/// Prefix for resumable `channel.v2` cursors issued by this plugin.
const CURSOR_PREFIX: &str = "gw:";

/// Valid `openlark-protocol::change::ChangeKind` values requested on `changes.subscribe`.
const SUBSCRIBE_CHANGE_KINDS: &[&str] = &["message", "chat", "reaction", "gap"];

/// `openlark-protocol::im::CHATS_LIST_MAX`.
const GATEWAY_CHATS_LIST_MAX: u32 = 100;

/// `openlark-protocol::im::MEMBERS_MAX`.
const GATEWAY_MEMBERS_MAX: u32 = 200;

/// `openlark-protocol::im::HISTORY_MAX`.
const GATEWAY_HISTORY_MAX: u32 = 100;

/// `openlark-protocol::org::limits::PEOPLE_SEARCH_MAX`.
const GATEWAY_PEOPLE_SEARCH_MAX: u32 = 50;

/// Live override applied when the gateway pushes explicit `auth_state` / `write_mode` transitions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct AuthOverride {
    auth_state: AuthState,
    write_policy: WritePolicy,
}

#[derive(Debug, Clone)]
struct SequencedEvent {
    pos: u64,
    envelope: InboundEnvelope,
}

#[derive(Default)]
struct StreamHub {
    head_pos: u64,
    earliest_pos: u64,
    events: VecDeque<SequencedEvent>,
    expired_cursors: HashSet<u64>,
    last_gw_seq: u64,
}

impl StreamHub {
    fn push(&mut self, mut envelope: InboundEnvelope) -> u64 {
        self.head_pos = self.head_pos.saturating_add(1);
        let pos = self.head_pos;
        if self.earliest_pos == 0 {
            self.earliest_pos = pos;
        }
        envelope.cursor = Some(SyncCursor::from(format!("{CURSOR_PREFIX}{pos}")));
        self.events.push_back(SequencedEvent { pos, envelope });
        while self.events.len() > MAX_RETAINED_STREAM_EVENTS {
            self.events.pop_front();
        }
        if let Some(front) = self.events.front() {
            self.earliest_pos = self.earliest_pos.max(front.pos);
        }
        pos
    }

    fn mark_expired(&mut self, pos: u64) {
        self.expired_cursors.insert(pos);
    }
}

struct SubAckState {
    unacked: VecDeque<u64>,
    acked_seq: u64,
    notify: Arc<Notify>,
}

struct SpaceCacheEntry {
    meta: SpaceMetadata,
    fetched_at: Instant,
}

/// Lookback window (7 days in ms) used by Tier 4b `@mention` sender-name scan.
const MENTION_SCAN_LOOKBACK_MS: i64 = 7 * 24 * 60 * 60 * 1000;

/// Lookahead tolerance (60 s in ms) used by Tier 4b `@mention` sender-name scan.
const MENTION_SCAN_LOOKAHEAD_MS: i64 = 60 * 1000;

/// Page size used by Tier 4a/4b lazy sender-name fallback scans.
const NAME_SCAN_PAGE_LIMIT: u32 = 50;

/// Prefix for deterministic offset cursors emitted by bounded directory pagination.
const DIR_OFFSET_PREFIX: &str = "off:";

/// Unified `channel.v2` [`ChannelDriver`] for Feishu / Lark via `openlark-gateway`.
pub struct OpenLarkDriver {
    pub(crate) settings: Settings,
    pub(crate) link: Arc<Link>,
    http: reqwest::Client,
    idem: Arc<Mutex<IdemStore>>,
    inbound_dedup: Arc<Mutex<InboundDedupStore>>,
    pacer: Arc<Mutex<AccountPacer>>,
    live_turns: Arc<LiveTurnManager>,
    name_book: Arc<Mutex<NameBook>>,
    self_org_cache: Arc<Mutex<Option<OrgMemberProfile>>>,
    stream_hub: Arc<Mutex<StreamHub>>,
    stream_notify: Arc<Notify>,
    barrier_tx: mpsc::Sender<tokio::sync::oneshot::Sender<()>>,
    subs: Arc<Mutex<HashMap<SubscriptionId, Arc<Mutex<SubAckState>>>>>,
    sub_seq: AtomicU64,
    enabled_caps: Arc<Mutex<Option<HashSet<CapabilityKey>>>>,
    auth_override: Arc<Mutex<Option<AuthOverride>>>,
    space_cache: Arc<Mutex<HashMap<String, SpaceCacheEntry>>>,
    inflight_spaces: Arc<Mutex<HashMap<String, Arc<Notify>>>>,
    started_at_ms: TimestampMs,
}

impl OpenLarkDriver {
    /// Starts the single shared gateway link and background change-stream feeder.
    pub fn start(settings: Settings, stop: watch::Receiver<bool>) -> Arc<Self> {
        let (changes_tx, changes_rx) = mpsc::channel(GATEWAY_CHANGES_CHANNEL_CAP);
        let (barrier_tx, barrier_rx) = mpsc::channel(32);
        let link = Link::start(&settings, stop.clone(), Some(changes_tx));

        let mut http_builder = reqwest::Client::builder().timeout(settings.timing.call_timeout);
        if is_loopback_url(&settings.gateway.media) {
            http_builder = http_builder.no_proxy();
        }
        let http = http_builder.build().expect("reqwest client builder");

        let initial_enabled = settings.enabled_capabilities.as_ref().map(|list| list.iter().copied().collect());
        let idem = Arc::new(Mutex::new(IdemStore::open(&settings.data)));
        let inbound_dedup = Arc::new(Mutex::new(InboundDedupStore::open(&settings.data)));
        let pacer = Arc::new(Mutex::new(AccountPacer::default()));
        let live_turns = LiveTurnManager::new(
            Arc::clone(&link),
            http.clone(),
            settings.gateway.uploads.clone(),
            settings.gateway_token.as_str().to_string(),
            DEFAULT_STREAM_UPDATE_INTERVAL_MS,
        );
        let name_book = Arc::new(Mutex::new(NameBook::open(&settings.data)));
        let driver = Arc::new(Self {
            settings,
            link,
            http,
            idem,
            inbound_dedup,
            pacer,
            live_turns,
            name_book,
            self_org_cache: Arc::new(Mutex::new(None)),
            stream_hub: Arc::new(Mutex::new(StreamHub::default())),
            stream_notify: Arc::new(Notify::new()),
            barrier_tx,
            subs: Arc::new(Mutex::new(HashMap::new())),
            sub_seq: AtomicU64::new(1),
            enabled_caps: Arc::new(Mutex::new(initial_enabled)),
            auth_override: Arc::new(Mutex::new(None)),
            space_cache: Arc::new(Mutex::new(HashMap::new())),
            inflight_spaces: Arc::new(Mutex::new(HashMap::new())),
            started_at_ms: TimestampMs::now_utc(),
        });

        tokio::spawn(driver.clone().run_feeder(changes_rx, barrier_rx, stop));
        driver
    }

    /// Graceful shutdown hook terminalizing all still-running Bot live execution cards to
    /// `Cancelled` so no spinning ghost cards remain after process exit.
    pub async fn shutdown_live_turns(&self) -> usize {
        self.live_turns.terminalize_all_for_shutdown().await
    }

    /// Returns the currently signed-in Feishu account identity, or `NotReady` before first hello.
    pub(crate) fn identity(&self) -> Result<Identity, ChannelError> {
        self.link.state().identity.ok_or_else(|| {
            ChannelError::simple(ChannelErrorCode::NotReady, RetryDirective::Backoff, ErrorScope::Connection)
        })
    }

    /// Calls a gateway RPC over the single shared connection and maps errors cleanly.
    pub(crate) async fn gw<T: DeserializeOwned>(&self, method: &'static str, params: Value) -> Result<T, ChannelError> {
        match self.link.call::<T>(method, params).await {
            Ok(v) => Ok(v),
            Err(e) => Err(self.gw_err(e).await),
        }
    }

    /// Converts a [`GwError`] into [`ChannelError`], triggering a fast session recheck on `session`.
    pub(crate) async fn gw_err(&self, err: GwError) -> ChannelError {
        self.gw_err_with(err, NotFoundKind::Message).await
    }

    async fn gw_err_with(&self, err: GwError, not_found: NotFoundKind) -> ChannelError {
        if err.code() == Some("session") {
            let _ = self.link.check().await;
        }
        map::map_gw_error(err, not_found)
    }

    /// Waits briefly at startup if gateway identity has not yet arrived.
    async fn wait_for_identity(&self) -> Result<Identity, ChannelError> {
        if let Some(id) = self.link.state().identity {
            return Ok(id);
        }
        let mut watch = self.link.watch();
        let deadline = tokio::time::sleep(self.settings.timing.hello_wait);
        tokio::pin!(deadline);
        loop {
            if let Some(id) = watch.borrow().identity.clone() {
                return Ok(id);
            }
            if watch.borrow().status == LinkStatus::Refused {
                return Err(ChannelError::simple(
                    ChannelErrorCode::AuthRevoked,
                    RetryDirective::Never,
                    ErrorScope::Connection,
                ));
            }
            tokio::select! {
                changed = watch.changed() => {
                    if changed.is_err() {
                        return Err(ChannelError::simple(ChannelErrorCode::NotReady, RetryDirective::Backoff, ErrorScope::Connection));
                    }
                }
                () = &mut deadline => {
                    return Err(ChannelError::simple(ChannelErrorCode::NotReady, RetryDirective::Backoff, ErrorScope::Connection));
                }
            }
        }
    }

    /// Computes live `(AuthState, WritePolicy, UpstreamState, detail_code)`.
    async fn compute_runtime_state(&self, st: &LinkState) -> (AuthState, WritePolicy, UpstreamState, Option<String>) {
        let base_write_policy = base_write_policy(st);
        let (base_auth, detail) = match (st.status, st.session) {
            (LinkStatus::Refused, _) => (AuthState::AuthRequired, Some("gateway_credential_refused".to_string())),
            (_, Session::Expired) => (AuthState::AuthRequired, Some("session_expired".to_string())),
            (_, Session::Locked) => (AuthState::Locked, Some("session_locked".to_string())),
            (LinkStatus::Up, Session::Ok) => (AuthState::Ready, None),
            (LinkStatus::Connecting | LinkStatus::Down, Session::Ok) => {
                (AuthState::Degraded, Some("gateway_disconnected".to_string()))
            }
        };
        let upstream = match (st.status, st.push_connected) {
            (LinkStatus::Up, Some(false)) => UpstreamState::Degraded,
            (LinkStatus::Up, _) => UpstreamState::Ok,
            _ => UpstreamState::Down,
        };
        if let Some(ov) = *self.auth_override.lock().await {
            return (ov.auth_state, ov.write_policy, upstream, detail);
        }
        (base_auth, base_write_policy, upstream, detail)
    }

    /// Classifies the signed-in account's tenant (`Enterprise` / `Personal` / `Community` / `Unknown`).
    fn classify_tenant(&self, identity: &Identity, st: &LinkState) -> TenantInfo {
        let has_org_dir = st.has_feature("org.v1") && (st.has_scope("org.read") || st.has_scope("people.read"));
        map::classify_tenant(identity, has_org_dir)
    }

    /// Determines whether the signed-in Feishu account is a Bot (`AccountMode::Bot`) or a
    /// delegated personal user account (`AccountMode::DelegatedUser`).
    fn account_mode_of(identity: &Identity) -> AccountMode {
        match identity.user.kind.as_deref().map(str::to_ascii_lowercase).as_deref() {
            Some("bot") | Some("app") => AccountMode::Bot,
            _ => AccountMode::DelegatedUser,
        }
    }

    /// Computes the dynamic capability matrix gated strictly by `account_mode ∩ tenant ∩ features ∩ scopes ∩ write_policy ∩ user config`.
    async fn compute_capabilities(&self, st: &LinkState, write_policy: WritePolicy) -> ChannelCapabilities {
        let account_mode = st.identity.as_ref().map(Self::account_mode_of).unwrap_or(AccountMode::DelegatedUser);
        let tenant_kind =
            st.identity.as_ref().map(|id| self.classify_tenant(id, st).kind).unwrap_or(TenantKind::Unknown);
        let enabled = self.enabled_caps.lock().await.clone();
        build_capabilities(st, account_mode, write_policy, tenant_kind, enabled.as_ref())
    }

    /// Fetches (and caches) `self_org_profile` for enterprise accounts when `people.get` is available.
    async fn fetch_self_org_profile(
        &self,
        identity: &Identity,
        st: &LinkState,
        tenant: &TenantInfo,
    ) -> Option<OrgMemberProfile> {
        if tenant.kind != TenantKind::Enterprise {
            return None;
        }
        if let Some(cached) = self.self_org_cache.lock().await.clone() {
            return Some(cached);
        }
        if !st.has_feature("org.v1") || !st.has_scope("people.read") {
            return None;
        }
        let card = self.link.call::<GwPersonCard>("people.get", json!({ "user": identity.user.id })).await.ok()?;
        let profile = map::org_member_profile_from_card(&card);
        if profile.validate().is_ok() {
            *self.self_org_cache.lock().await = Some(profile.clone());
            Some(profile)
        } else {
            None
        }
    }

    /// Records inline sender and `@mention` display names into the persistent bounded `NameBook`
    /// (Tier 2 `MessageInline`).
    async fn record_inline_names(&self, msg: &GwMessage) {
        let mut book = self.name_book.lock().await;
        if let Some(name) = map::display(&msg.sender) {
            book.record(&msg.sender.id, &name, NameResolutionSource::MessageInline);
        }
        for mention in &msg.mentions {
            if !mention.user.is_empty()
                && !mention.user.eq_ignore_ascii_case("all")
                && !mention.user.eq_ignore_ascii_case("here")
                && let Some(name) = mention.name.as_deref().map(str::trim).filter(|s| !s.is_empty())
            {
                book.record(&mention.user, name, NameResolutionSource::MessageInline);
            }
        }
    }

    /// Executes the plugin-side 4-tier sender display name fallback chain (`protocol.rs` §3.5) so
    /// Hub and Web never match platform-specific opaque ID prefixes:
    /// - Tier 1: `Directory` (`people.batch`)
    /// - Tier 2: `MessageInline` (sender field or `@mention` in the same message)
    /// - Tier 3: `CachedRoster` (persistent bounded LRU `name-book.json`)
    /// - Tier 4a: `MemberScan` (bounded lazy resumable `chats.members` pagination)
    /// - Tier 4b: `MentionWindow` (bounded surrounding `messages.history` `@mention` scan)
    /// - Fallback: `Unresolved` (`display_name = None`)
    async fn resolve_sender_name(
        &self,
        space_id: &str,
        sender: &mut PrincipalRef,
        mentions: &[GwMention],
        created_ms: i64,
    ) {
        // Tier 2a: already resolved inline on the message sender.
        if let Some(name) = sender.display_name.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            let src = sender.name_source.unwrap_or(NameResolutionSource::MessageInline);
            sender.name_source = Some(src);
            self.name_book.lock().await.record(sender.id.as_str(), name, src);
            return;
        }
        if sender.kind == PrincipalKind::System || sender.id.as_str() == "unknown" {
            sender.name_source = Some(NameResolutionSource::Unresolved);
            return;
        }

        // Tier 2b: `@mention` display name inside the same message payload.
        if let Some(name) = mentions
            .iter()
            .find(|m| m.user == sender.id.as_str())
            .and_then(|m| m.name.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            sender.display_name = Some(name.to_string());
            sender.name_source = Some(NameResolutionSource::MessageInline);
            self.name_book.lock().await.record(sender.id.as_str(), name, NameResolutionSource::MessageInline);
            return;
        }

        let st = self.link.state();

        // Tier 1: authoritative directory lookup (`people.batch`) when permitted.
        if st.has_feature("org.v1")
            && st.has_scope("people.read")
            && let Ok(people) = self.link.call::<People>("people.batch", json!({ "users": [sender.id.as_str()] })).await
            && let Some(person) = people.people.into_iter().find(|p| p.user.id == sender.id.as_str())
            && let Some(name) = map::display(&person.user)
        {
            sender.display_name = Some(name.clone());
            sender.name_source = Some(NameResolutionSource::Directory);
            self.name_book.lock().await.record(sender.id.as_str(), &name, NameResolutionSource::Directory);
            return;
        }

        // Tier 3: persistent bounded LRU roster (`name-book.json`).
        if let Some(cached) = self.name_book.lock().await.lookup(sender.id.as_str()) {
            sender.display_name = Some(cached);
            sender.name_source = Some(NameResolutionSource::CachedRoster);
            return;
        }

        // Tier 4a: lazy bounded space member pagination (<= MEMBER_SCAN_MAX_PAGES_PER_ROUND per round,
        // <= MEMBER_SCAN_TOTAL_PAGES_CAP total per space).
        if st.has_feature("chat_members.v1") && st.has_scope("chats.read") && is_valid_opaque_id(space_id) {
            for _ in 0..MEMBER_SCAN_MAX_PAGES_PER_ROUND {
                let prog = self.name_book.lock().await.member_scan_progress(space_id);
                if prog.exhausted {
                    break;
                }
                let mut params = Map::new();
                params.insert("chat".to_string(), json!(space_id));
                params.insert("limit".to_string(), json!(NAME_SCAN_PAGE_LIMIT));
                if let Some(cur) = prog.next_cursor {
                    params.insert("cursor".to_string(), json!(cur));
                }
                let Ok(page) = self.link.call::<ChatMembersPage>("chats.members", Value::Object(params)).await else {
                    break;
                };
                let mut found: Option<String> = None;
                {
                    let mut book = self.name_book.lock().await;
                    for m in &page.items {
                        if let Some(name) = map::display(&m.user) {
                            book.record(&m.user.id, &name, NameResolutionSource::MemberScan);
                            if m.user.id == sender.id.as_str() {
                                found = Some(name);
                            }
                        }
                    }
                    book.record_member_scan_page(space_id, page.next_cursor, page.complete.unwrap_or(false));
                }
                if let Some(name) = found {
                    sender.display_name = Some(name);
                    sender.name_source = Some(NameResolutionSource::MemberScan);
                    return;
                }
            }
        }

        // Tier 4b: bounded surrounding `@mention` scan (<= MENTION_SCAN_WINDOW_PAGES pages).
        if st.has_feature("history_time.v1") && st.has_scope("messages.read") && is_valid_opaque_id(space_id) {
            let mut cursor: Option<String> = None;
            let from_ms = created_ms.saturating_sub(MENTION_SCAN_LOOKBACK_MS).max(0);
            let to_ms = created_ms.saturating_add(MENTION_SCAN_LOOKAHEAD_MS);
            for _ in 0..MENTION_SCAN_WINDOW_PAGES {
                let mut params = Map::new();
                params.insert("chat".to_string(), json!(space_id));
                params.insert("limit".to_string(), json!(NAME_SCAN_PAGE_LIMIT));
                if let Some(cur) = cursor.take() {
                    params.insert("after".to_string(), json!(cur));
                } else {
                    params.insert("at_ms".to_string(), json!(from_ms));
                    params.insert("at_direction".to_string(), json!("after"));
                }
                let Ok(page) = self.link.call::<GwHistoryPage>("messages.history", Value::Object(params)).await else {
                    break;
                };
                let mut found: Option<String> = None;
                let mut passed_window = false;
                {
                    let mut book = self.name_book.lock().await;
                    for item in &page.items {
                        if item.created_ms > to_ms {
                            passed_window = true;
                            continue;
                        }
                        if let Some(name) = map::display(&item.sender) {
                            book.record(&item.sender.id, &name, NameResolutionSource::MessageInline);
                            if item.sender.id == sender.id.as_str() && found.is_none() {
                                found = Some(name);
                            }
                        }
                        for mention in &item.mentions {
                            if let Some(name) = mention.name.as_deref().map(str::trim).filter(|s| !s.is_empty())
                                && !mention.user.is_empty()
                                && !mention.user.eq_ignore_ascii_case("all")
                                && !mention.user.eq_ignore_ascii_case("here")
                            {
                                book.record(&mention.user, name, NameResolutionSource::MentionWindow);
                                if mention.user == sender.id.as_str() {
                                    found = Some(name.to_string());
                                }
                            }
                        }
                    }
                }
                if let Some(name) = found {
                    sender.display_name = Some(name);
                    sender.name_source = Some(NameResolutionSource::MentionWindow);
                    return;
                }
                if passed_window {
                    break;
                }
                cursor = page.next;
                if cursor.is_none() {
                    break;
                }
            }
        }

        sender.name_source = Some(NameResolutionSource::Unresolved);
    }

    fn build_limits(&self) -> ChannelLimits {
        ChannelLimits {
            max_attachment_bytes: Some(DEFAULT_MAX_ATTACHMENT_BYTES),
            max_unacked_batches: DEFAULT_MAX_UNACKED_BATCHES,
            ..ChannelLimits::default()
        }
    }

    async fn check_write_guard(
        &self,
        expected_sender: &PrincipalId,
        expected_mode: AccountMode,
    ) -> Result<(Identity, LinkState, WritePolicy), ChannelError> {
        let st = self.link.state();
        let (_, write_policy, _, _) = self.compute_runtime_state(&st).await;
        if write_policy == WritePolicy::Forbidden {
            return Err(ChannelError::write_forbidden());
        }
        let id = self.identity()?;
        let actual_mode = Self::account_mode_of(&id);
        if expected_mode != actual_mode || expected_sender.as_str() != id.user.id {
            return Err(ChannelError::account_changed(expected_mode, actual_mode));
        }
        Ok((id, st, write_policy))
    }

    async fn push_inbound_event(&self, event: InboundEvent, occurred_at: TimestampMs) {
        let now = TimestampMs::now_utc();
        let mut hub = self.stream_hub.lock().await;
        let next_id = hub.head_pos.saturating_add(1);
        let env = InboundEnvelope {
            event_id: EventId::from(format!("ol-ev-{next_id}")),
            cursor: None,
            occurred_at,
            time_precision_ms: TIME_PRECISION_MS,
            received_at: now,
            payload: event,
        };
        hub.push(env);
        drop(hub);
        self.stream_notify.notify_waiters();
    }

    async fn run_feeder(
        self: Arc<Self>,
        mut changes_rx: mpsc::Receiver<Vec<Change>>,
        mut barrier_rx: mpsc::Receiver<tokio::sync::oneshot::Sender<()>>,
        mut stop: watch::Receiver<bool>,
    ) {
        let mut link_watch = self.link.watch();
        let mut subscribed_conn_ptr: Option<usize> = None;
        let mut last_auth_pair: Option<(AuthState, WritePolicy)> = None;

        // Try initial subscription immediately if link is already up.
        self.maybe_subscribe_gateway(&mut subscribed_conn_ptr, &mut last_auth_pair).await;

        loop {
            tokio::select! {
                biased;
                _ = stop.changed() => break,
                maybe_batch = changes_rx.recv() => {
                    let Some(batch) = maybe_batch else { break };
                    self.ingest_gateway_changes(batch).await;
                }
                changed = link_watch.changed() => {
                    if changed.is_err() {
                        break;
                    }
                    self.maybe_subscribe_gateway(&mut subscribed_conn_ptr, &mut last_auth_pair).await;
                }
                maybe_barrier = barrier_rx.recv() => {
                    let Some(tx) = maybe_barrier else { break };
                    while let Ok(batch) = changes_rx.try_recv() {
                        self.ingest_gateway_changes(batch).await;
                    }
                    let _ = tx.send(());
                }
            }
        }
    }

    /// Flushes every change frame already queued on the shared gateway FIFO WebSocket through
    /// `run_feeder` into `StreamHub` so `SubscribeFrom::Now` captures a strict linearizable
    /// watermark with zero pre-watermark leakage.
    async fn sync_gateway_watermark(&self) {
        if let Some(conn) = self.link.state().conn {
            let _ = conn.call::<Value>("me.get", json!({})).await;
        }
        let (tx, rx) = tokio::sync::oneshot::channel();
        if self.barrier_tx.send(tx).await.is_ok() {
            let _ = rx.await;
        }
    }

    async fn maybe_subscribe_gateway(
        &self,
        subscribed_conn_ptr: &mut Option<usize>,
        last_auth_pair: &mut Option<(AuthState, WritePolicy)>,
    ) {
        let st = self.link.state();
        let (auth_state, write_policy, _, reason_code) = self.compute_runtime_state(&st).await;
        if let Some(prev) = *last_auth_pair
            && prev != (auth_state, write_policy)
        {
            self.push_inbound_event(
                InboundEvent::AuthStateChanged(AuthStateEvent { auth_state, write_policy, reason_code }),
                TimestampMs::now_utc(),
            )
            .await;
        }
        *last_auth_pair = Some((auth_state, write_policy));

        if st.status != LinkStatus::Up || st.session != Session::Ok {
            *subscribed_conn_ptr = None;
            return;
        }
        let Some(conn) = st.conn.clone() else {
            return;
        };
        if !st.has_feature("changes.v1") || !st.has_scope("messages.read") {
            return;
        }
        let ptr = Arc::as_ptr(&conn) as usize;
        if *subscribed_conn_ptr == Some(ptr) {
            return;
        }

        let after = self.stream_hub.lock().await.last_gw_seq;
        let params = if after > 0 {
            json!({ "after": after, "kinds": SUBSCRIBE_CHANGE_KINDS })
        } else {
            json!({ "from_head": true, "kinds": SUBSCRIBE_CHANGE_KINDS })
        };
        match conn.call::<Subscribed>("changes.subscribe", params).await {
            Ok(sub) => {
                *subscribed_conn_ptr = Some(ptr);
                let mut hub = self.stream_hub.lock().await;
                let prev_seq = hub.last_gw_seq;
                if prev_seq > 0 && sub.earliest > prev_seq.saturating_add(1) {
                    let now = TimestampMs::now_utc();
                    let gap = InboundEvent::StreamGap(StreamGapEvent {
                        reason: StreamGapReason::UpstreamReconnect,
                        affected_spaces: GapScope::All,
                        from_ms: TimestampMs::new(now.as_i64().saturating_sub(60_000)),
                        to_ms: now,
                    });
                    drop(hub);
                    self.push_inbound_event(gap, now).await;
                } else if hub.last_gw_seq == 0 {
                    hub.last_gw_seq = sub.after.max(sub.head);
                }
            }
            Err(e) => {
                tracing::warn!("gateway changes.subscribe failed: {e}");
            }
        }
    }

    async fn ingest_gateway_changes(&self, batch: Vec<Change>) {
        let self_id = self.link.state().identity.map(|i| i.user.id).unwrap_or_default();
        for ch in batch {
            {
                let mut hub = self.stream_hub.lock().await;
                if ch.seq > hub.last_gw_seq {
                    hub.last_gw_seq = ch.seq;
                }
            }
            let occurred_at = ch.at_ms.map(TimestampMs::new).unwrap_or_else(TimestampMs::now_utc);
            match ch.kind.as_str() {
                "message" => {
                    self.ingest_message_change(ch, &self_id, occurred_at).await;
                }
                "system_notice" => {
                    let space_id = ch.chat.as_ref().map(|c| c.id().to_string()).unwrap_or_default();
                    if !is_valid_opaque_id(&space_id) {
                        continue;
                    }
                    let text = ch.text.as_deref().unwrap_or("Space system activity");
                    let notice_kind = map::classify_system_notice(text, ch.notice_kind.as_deref());
                    let event = InboundEvent::SystemNotice(steve_channel_api::SystemNoticeEvent {
                        space_id: RemoteSpaceId::from(space_id),
                        thread_id: None,
                        notice_kind,
                        content: steve_channel_api::MessageContent::plain(text),
                        actor: ch.actor.as_ref().map(|u| map::principal_ref(u, None)),
                    });
                    self.push_inbound_event(event, occurred_at).await;
                }
                "reaction" => {
                    let Some(space_id) = ch.chat.as_ref().map(|c| c.id().to_string()).filter(|s| is_valid_opaque_id(s))
                    else {
                        continue;
                    };
                    let Some(msg_id) = ch.message_id.as_deref().filter(|s| is_valid_opaque_id(s)) else {
                        continue;
                    };
                    let Some(rx) = ch.reaction else {
                        continue;
                    };
                    let emoji_raw = rx.emoji.trim();
                    if emoji_raw.is_empty() {
                        continue;
                    }
                    let op = match rx.action.trim().to_ascii_lowercase().as_str() {
                        "remove" | "delete" => ReactionOp::Remove,
                        _ => ReactionOp::Add,
                    };
                    let actor = map::principal_ref(&rx.user, None);
                    let actor_origin = if rx.auto {
                        ActorOrigin::SelfViaPlugin { idempotency_key: None }
                    } else if rx.mine || ch.mine || actor.id.as_str() == self_id {
                        ActorOrigin::SelfManual
                    } else {
                        ActorOrigin::Peer
                    };
                    let rx_occurred_at = rx.at_ms.map(TimestampMs::new).unwrap_or(occurred_at);
                    let event = InboundEvent::ReactionChanged(ReactionChangedEvent {
                        target: MessageLocator::from_source(space_id, msg_id),
                        actor,
                        actor_origin,
                        emoji: emoji::lark_key_to_emoji_ref(emoji_raw),
                        op,
                        reaction_id: None,
                    });
                    self.push_inbound_event(event, rx_occurred_at).await;
                }
                "gap" => {
                    let reason = match ch.reason.as_deref() {
                        Some("buffer_overflow") => StreamGapReason::BufferOverflow,
                        Some("cursor_expired") => StreamGapReason::CursorExpired,
                        Some("permission_changed") => StreamGapReason::PermissionChanged,
                        _ => StreamGapReason::UpstreamReconnect,
                    };
                    let affected_spaces = if ch.chats.is_empty() {
                        GapScope::All
                    } else {
                        GapScope::List { spaces: ch.chats.into_iter().map(RemoteSpaceId::from).collect() }
                    };
                    let to_ms = ch.to_ms.map(TimestampMs::new).unwrap_or(occurred_at);
                    let from_ms =
                        ch.from_ms.map(TimestampMs::new).unwrap_or_else(|| TimestampMs::new(to_ms.as_i64() - 60_000));
                    self.push_inbound_event(
                        InboundEvent::StreamGap(StreamGapEvent { reason, affected_spaces, from_ms, to_ms }),
                        occurred_at,
                    )
                    .await;
                }
                "auth_state" => {
                    let st = self.link.state();
                    let (cur_auth, cur_wp, _, _) = self.compute_runtime_state(&st).await;
                    let auth_state = match ch.auth_state.as_deref() {
                        Some("ready") => AuthState::Ready,
                        Some("auth_required") | Some("expired") => AuthState::AuthRequired,
                        Some("locked") => AuthState::Locked,
                        Some("degraded") => AuthState::Degraded,
                        _ => cur_auth,
                    };
                    let write_policy = match ch.write_mode.as_deref() {
                        Some("allowed") | Some("open") => WritePolicy::Allowed,
                        Some("restricted") | Some("self") | Some("allowlist") => WritePolicy::Restricted,
                        Some("forbidden") | Some("none") => WritePolicy::Forbidden,
                        _ => cur_wp,
                    };
                    *self.auth_override.lock().await = Some(AuthOverride { auth_state, write_policy });
                    self.push_inbound_event(
                        InboundEvent::AuthStateChanged(AuthStateEvent {
                            auth_state,
                            write_policy,
                            reason_code: ch.reason_code,
                        }),
                        occurred_at,
                    )
                    .await;
                }
                "cursor_expired" => {
                    let target_pos = ch
                        .message_id
                        .as_deref()
                        .and_then(parse_cursor_pos)
                        .or_else(|| ch.at_ms.and_then(|n| u64::try_from(n).ok()));
                    if let Some(pos) = target_pos {
                        self.stream_hub.lock().await.mark_expired(pos);
                    }
                }
                "interaction" => {
                    let Some(space_id) = ch.chat.as_ref().map(|c| c.id().to_string()).filter(|s| is_valid_opaque_id(s))
                    else {
                        continue;
                    };
                    let Some(interaction_id) =
                        ch.interaction_id.as_deref().filter(|s| is_valid_opaque_id(s)).map(InteractionId::from)
                    else {
                        continue;
                    };
                    let Some(action_id) = ch.action_id.as_deref().filter(|s| !s.trim().is_empty()).map(ActionId::from)
                    else {
                        continue;
                    };
                    let target = match ch.message_id.as_deref().filter(|s| is_valid_opaque_id(s)) {
                        Some(mid) => MessageLocator::from_source(space_id.clone(), mid),
                        None => MessageLocator::from_source(space_id.clone(), "src_card"),
                    };
                    let actor_user = ch.actor.clone().unwrap_or_default();
                    let actor = map::principal_ref(&actor_user, None);
                    let ev = InteractionEvent {
                        interaction_id: interaction_id.clone(),
                        deadline_ms: ch.deadline_ms.unwrap_or(INTERACTION_ACK_DEADLINE_MS),
                        space_id: RemoteSpaceId::from(space_id),
                        thread_id: ch.thread.as_deref().filter(|s| is_valid_opaque_id(s)).map(ThreadId::from),
                        target,
                        actor,
                        action_id,
                        values: ch.values,
                    };
                    match self.live_turns.prevalidate_and_track_interaction(&ev).await {
                        PrevalidationVerdict::ForwardToHub => {
                            self.push_inbound_event(InboundEvent::InteractionTriggered(ev), occurred_at).await;
                        }
                        PrevalidationVerdict::RejectLocally { code, reason } => {
                            tracing::debug!(
                                interaction_id = %interaction_id,
                                reason,
                                "rejected card callback locally at plugin pre-validation"
                            );
                            self.live_turns.send_local_reject_toast(&interaction_id, code).await;
                        }
                    }
                }
                "interaction_expired" => {
                    if let Some(interaction_id) =
                        ch.interaction_id.as_deref().filter(|s| is_valid_opaque_id(s)).map(InteractionId::from)
                    {
                        let deadline = ch.deadline_ms.unwrap_or(INTERACTION_ACK_DEADLINE_MS);
                        self.live_turns.mark_interaction_expired(interaction_id, deadline).await;
                    }
                }
                _ => {}
            }
        }
    }

    async fn ingest_message_change(&self, ch: Change, self_id: &str, occurred_at: TimestampMs) {
        let op = ch.op.as_deref().unwrap_or("upsert");
        if matches!(op, "recall" | "delete") {
            let space_id = ch
                .chat
                .as_ref()
                .map(|c| c.id().to_string())
                .or_else(|| ch.message.as_ref().and_then(|m| m.get("chat")).and_then(Value::as_str).map(str::to_string))
                .unwrap_or_default();
            let msg_id = ch
                .message_id
                .clone()
                .or_else(|| ch.message.as_ref().and_then(|m| m.get("id")).and_then(Value::as_str).map(str::to_string))
                .unwrap_or_default();
            if !is_valid_opaque_id(&space_id) || !is_valid_opaque_id(&msg_id) {
                return;
            }
            let actor_ref = ch.actor.as_ref().map(|u| map::principal_ref(u, None));
            let actor_origin = if ch.mine || actor_ref.as_ref().is_some_and(|a| a.id.as_str() == self_id) {
                ActorOrigin::SelfManual
            } else {
                ActorOrigin::Peer
            };
            let ev = InboundEvent::MessageDeleted(MessageDeletedEvent {
                target: MessageLocator::from_source(space_id, msg_id),
                deleted_at: occurred_at,
                actor: actor_ref,
                actor_origin,
                reason: map::parse_delete_reason(ch.reason.as_deref()),
            });
            self.push_inbound_event(ev, occurred_at).await;
            return;
        }

        let Some(raw_msg) = ch.message else { return };
        let Ok(msg) = serde_json::from_value::<GwMessage>(raw_msg) else {
            return;
        };
        if !is_valid_opaque_id(&msg.chat) || !is_valid_opaque_id(&msg.id) {
            return;
        }
        if map::is_system_message(&msg) {
            let notice = map::system_notice_from_message(&msg, self_id, ch.notice_kind.as_deref());
            self.push_inbound_event(InboundEvent::SystemNotice(notice), TimestampMs::new(msg.created_ms)).await;
            return;
        }

        if op == "update" || ch.edited_ms.is_some() {
            let (new_content, _) = map::message_content(&msg, self_id);
            let edited_at = ch.edited_ms.or(msg.edited_ms).map(TimestampMs::new).unwrap_or(occurred_at);
            let editor = map::principal_ref(&msg.sender, None);
            let actor_origin =
                if ch.mine || msg.sender.id == self_id { ActorOrigin::SelfManual } else { ActorOrigin::Peer };
            let target = MessageLocator {
                space_id: RemoteSpaceId::from(msg.chat.clone()),
                source_id: Some(MessageSourceId::from(msg.id.clone())),
                platform_id: msg.platform_id.as_deref().filter(|s| is_valid_opaque_id(s)).map(PlatformMessageId::from),
            };
            let ev = InboundEvent::MessageEdited(MessageEditedEvent {
                target,
                edited_at,
                revision: None,
                editor: Some(editor),
                actor_origin,
                new_content,
            });
            self.push_inbound_event(ev, edited_at).await;
            return;
        }

        // Standard new message (`upsert`): suppress WebSocket redeliveries via 1,024-entry
        // persistent SHA-256 receipt window (`dsh-plugin-lark/src/inbound-dedup.ts`), then
        // resolve G4 echo attribution via IdemStore + 4-tier sender name fallback.
        let dedup_key = format!("{}\0{}", msg.chat, msg.id);
        if self.inbound_dedup.lock().await.begin_or_is_duplicate("msg", &dedup_key) {
            return;
        }
        self.record_inline_names(&msg).await;
        let (preview_content, _) = map::message_content(&msg, self_id);
        let is_self = ch.mine || msg.sender.id == self_id;
        let plugin_idem = if is_self {
            self.idem.lock().await.lookup_plugin_echo(
                &msg.id,
                msg.platform_id.as_deref(),
                &msg.chat,
                &preview_content.plain_fallback,
            )
        } else {
            None
        };
        let actor_origin =
            map::resolve_actor_origin(if is_self { self_id } else { &msg.sender.id }, self_id, plugin_idem, false);
        let mut created = map::message_created(&msg, self_id, actor_origin, false);
        self.resolve_sender_name(&msg.chat, &mut created.sender, &msg.mentions, msg.created_ms).await;
        self.push_inbound_event(InboundEvent::MessageCreated(created), TimestampMs::new(msg.created_ms)).await;
        self.inbound_dedup.lock().await.complete("msg", &dedup_key);
    }

    async fn fetch_space_uncached(&self, space_id: &RemoteSpaceId) -> Result<SpaceMetadata, ChannelError> {
        let st = self.link.state();
        if !st.has_feature("im.v1") || !st.has_scope("chats.read") {
            let reason = if !st.has_feature("im.v1") {
                CapabilityGapReason::PlatformUnsupported
            } else {
                CapabilityGapReason::MissingPermission { scope_code: "chats.read".to_string() }
            };
            return Err(ChannelError::capability_unsupported(CapabilityKey::Audience, reason));
        }
        match self.link.call::<Chat>("chats.get", json!({ "chat": space_id.as_str() })).await {
            Ok(chat) => Ok(map::space_metadata(&chat)),
            Err(e) => Err(self.gw_err_with(e, NotFoundKind::Space).await),
        }
    }
}

#[async_trait]
impl ChannelDriver for OpenLarkDriver {
    async fn hello(&self) -> Result<ChannelHello, ChannelError> {
        let identity = self.wait_for_identity().await?;
        let st = self.link.state();
        let (auth_state, write_policy, _, _) = self.compute_runtime_state(&st).await;
        let tenant = self.classify_tenant(&identity, &st);
        let self_org_profile = self.fetch_self_org_profile(&identity, &st, &tenant).await;
        let account_mode = Self::account_mode_of(&identity);
        let enabled = self.enabled_caps.lock().await.clone();
        let capabilities = build_capabilities(&st, account_mode, write_policy, tenant.kind, enabled.as_ref());

        let mut profiles = vec![ProfileDecl {
            id: CHANNEL_PROFILE_ID.to_string(),
            spec_version: DEFAULT_SPEC_VERSION,
            capabilities: active_channel_capability_names(&capabilities),
        }];
        profiles.extend(connector::profile_decls(&st));

        let self_source = if capabilities.directory.is_usable() {
            NameResolutionSource::Directory
        } else {
            NameResolutionSource::MessageInline
        };
        let self_principal = map::principal_ref_with_source(&identity.user, None, self_source);
        if let Some(name) = self_principal.display_name.as_deref() {
            self.name_book.lock().await.record(self_principal.id.as_str(), name, self_source);
        }

        let hello = ChannelHello {
            protocol_version: CHANNEL_PROTOCOL_VERSION,
            plugin_id: PluginId::from(PLUGIN_ID),
            plugin_version: crate::PLUGIN_VERSION.to_string(),
            platform_code: PlatformCode::from(PLATFORM_CODE),
            profiles,
            account_mode,
            realm: map::realm(&identity.tenant_id),
            tenant,
            self_org_profile,
            self_principal,
            auth_state,
            write_policy,
            time_precision_ms: TIME_PRECISION_MS,
            time_ms: TimestampMs::now_utc(),
            limits: self.build_limits(),
            capabilities,
        };
        hello.validate()?;
        Ok(hello)
    }

    async fn ping(&self) -> Result<TimestampMs, ChannelError> {
        Ok(TimestampMs::now_utc())
    }

    async fn health(&self) -> Result<DriverHealth, ChannelError> {
        let st = self.link.state();
        let (auth_state, write_policy, upstream_state, detail_code) = self.compute_runtime_state(&st).await;
        Ok(DriverHealth { auth_state, write_policy, upstream_state, since_ms: self.started_at_ms, detail_code })
    }

    async fn disconnect(&self, req: DisconnectReq) -> Result<DisconnectRes, ChannelError> {
        let _ = self.shutdown_live_turns().await;
        self.name_book.lock().await.flush();
        if !req.revoke_upstream {
            return Ok(DisconnectRes { revoke_status: RevokeStatus::Skipped, reason_code: None, manual_command: None });
        }
        let st = self.link.state();
        if !st.has_feature("cred.v1") {
            return Ok(DisconnectRes {
                revoke_status: RevokeStatus::Unsupported,
                reason_code: Some("gateway_revoke_unsupported".to_string()),
                manual_command: Some(MANUAL_REVOKE_COMMAND.to_string()),
            });
        }
        match self.link.call::<Value>("cred.revoke_self", json!({})).await {
            Ok(_) => {
                Ok(DisconnectRes { revoke_status: RevokeStatus::Revoked, reason_code: None, manual_command: None })
            }
            Err(e) => {
                let code = e.code().unwrap_or("gateway_revoke_failed").to_string();
                Ok(DisconnectRes {
                    revoke_status: RevokeStatus::Failed,
                    reason_code: Some(code),
                    manual_command: Some(MANUAL_REVOKE_COMMAND.to_string()),
                })
            }
        }
    }

    async fn configure_capabilities(&self, req: ConfigureCapabilitiesReq) -> Result<ChannelCapabilities, ChannelError> {
        {
            let mut guard = self.enabled_caps.lock().await;
            *guard = if req.enabled_capabilities.is_empty() {
                None
            } else {
                Some(req.enabled_capabilities.into_iter().collect())
            };
        }
        let st = self.link.state();
        let (_, write_policy, _, _) = self.compute_runtime_state(&st).await;
        let caps = self.compute_capabilities(&st, write_policy).await;
        self.push_inbound_event(InboundEvent::CapabilitiesChanged(caps.clone()), TimestampMs::now_utc()).await;
        Ok(caps)
    }

    async fn subscribe(&self, req: SubscribeReq) -> Result<(SubscribeRes, mpsc::Receiver<InboundBatch>), ChannelError> {
        self.sync_gateway_watermark().await;
        let (start_after, resumed) = {
            let hub = self.stream_hub.lock().await;
            match &req.from {
                SubscribeFrom::Now => (hub.head_pos, false),
                SubscribeFrom::Resume { cursor } => {
                    let Some(pos) = parse_cursor_pos(cursor.as_str()) else {
                        return Err(ChannelError::simple(
                            ChannelErrorCode::CursorUnknown,
                            RetryDirective::Never,
                            ErrorScope::Operation,
                        ));
                    };
                    if hub.expired_cursors.contains(&pos)
                        || (hub.earliest_pos > 0 && pos < hub.earliest_pos.saturating_sub(1))
                    {
                        return Err(ChannelError::simple(
                            ChannelErrorCode::CursorTooOld,
                            RetryDirective::Never,
                            ErrorScope::Operation,
                        ));
                    }
                    if pos == 0 || pos > hub.head_pos {
                        return Err(ChannelError::simple(
                            ChannelErrorCode::CursorUnknown,
                            RetryDirective::Never,
                            ErrorScope::Operation,
                        ));
                    }
                    (pos, true)
                }
            }
        };

        let sub_num = self.sub_seq.fetch_add(1, Ordering::Relaxed);
        let sub_id = SubscriptionId::from(format!("ol-sub-{sub_num}"));
        let ack_state = Arc::new(Mutex::new(SubAckState {
            unacked: VecDeque::new(),
            acked_seq: 0,
            notify: Arc::new(Notify::new()),
        }));
        self.subs.lock().await.insert(sub_id.clone(), ack_state.clone());

        let max_unacked = self.build_limits().clamped_to_ceiling().max_unacked_batches;
        let (tx, rx) = mpsc::channel::<InboundBatch>(max_unacked.max(1));
        let hub = self.stream_hub.clone();
        let stream_notify = self.stream_notify.clone();
        let subs_map = self.subs.clone();
        let sub_id_bg = sub_id.clone();

        tokio::spawn(async move {
            let mut cursor_pos = start_after;
            let mut batch_seq = 0u64;
            loop {
                // Respect bounded `max_unacked_batches` window before popping the next event.
                loop {
                    let wait_notify = {
                        let st = ack_state.lock().await;
                        if st.unacked.len() < max_unacked { None } else { Some(st.notify.clone()) }
                    };
                    match wait_notify {
                        None => break,
                        Some(n) => {
                            if tx.is_closed() {
                                subs_map.lock().await.remove(&sub_id_bg);
                                return;
                            }
                            tokio::select! {
                                () = n.notified() => {}
                                () = tx.closed() => {
                                    subs_map.lock().await.remove(&sub_id_bg);
                                    return;
                                }
                            }
                        }
                    }
                }

                // Register notification future before inspecting ring buffer to prevent lost wakes.
                let notified = stream_notify.notified();
                let next_item = {
                    let h = hub.lock().await;
                    h.events.iter().find(|ev| ev.pos > cursor_pos).cloned()
                };
                let Some(item) = next_item else {
                    if tx.is_closed() {
                        break;
                    }
                    tokio::select! {
                        () = notified => continue,
                        () = tx.closed() => break,
                    }
                };

                cursor_pos = item.pos;
                batch_seq = batch_seq.saturating_add(1);
                let cursor = item
                    .envelope
                    .cursor
                    .clone()
                    .unwrap_or_else(|| SyncCursor::from(format!("{CURSOR_PREFIX}{cursor_pos}")));
                let batch = InboundBatch {
                    subscription: sub_id_bg.clone(),
                    seq: batch_seq,
                    cursor,
                    events: vec![item.envelope],
                };
                {
                    let mut st = ack_state.lock().await;
                    st.unacked.push_back(batch_seq);
                }
                if tx.send(batch).await.is_err() {
                    break;
                }
            }
            subs_map.lock().await.remove(&sub_id_bg);
        });

        Ok((SubscribeRes { subscription: sub_id, watermark_ms: TimestampMs::now_utc(), resumed, next_seq: 1 }, rx))
    }

    async fn ack(&self, req: AckBatchReq) -> Result<(), ChannelError> {
        let Some(ack_state) = self.subs.lock().await.get(&req.subscription).cloned() else {
            return Err(ChannelError::invalid_field("subscription", "unknown_subscription"));
        };
        let notify = {
            let mut st = ack_state.lock().await;
            if req.seq > st.acked_seq {
                st.acked_seq = req.seq;
                while st.unacked.front().is_some_and(|&s| s <= st.acked_seq) {
                    st.unacked.pop_front();
                }
            }
            st.notify.clone()
        };
        notify.notify_waiters();
        Ok(())
    }

    async fn get_space(&self, space_id: &RemoteSpaceId) -> Result<SpaceMetadata, ChannelError> {
        if !is_valid_opaque_id(space_id.as_str()) {
            return Err(ChannelError::invalid_field("space_id", "invalid_opaque_id"));
        }
        let key = space_id.as_str().to_string();
        loop {
            if let Some(entry) = self.space_cache.lock().await.get(&key)
                && entry.fetched_at.elapsed() < SPACE_CACHE_TTL
            {
                return Ok(entry.meta.clone());
            }
            let waiter = {
                let mut inflight = self.inflight_spaces.lock().await;
                if let Some(existing) = inflight.get(&key) {
                    Some(existing.clone())
                } else {
                    inflight.insert(key.clone(), Arc::new(Notify::new()));
                    None
                }
            };
            if let Some(notify) = waiter {
                notify.notified().await;
                continue;
            }
            let res = self.fetch_space_uncached(space_id).await;
            if let Ok(ref meta) = res {
                let mut cache = self.space_cache.lock().await;
                if cache.len() >= SPACE_CACHE_MAX_ENTRIES {
                    cache.retain(|_, v| v.fetched_at.elapsed() < SPACE_CACHE_TTL);
                }
                cache.insert(key.clone(), SpaceCacheEntry { meta: meta.clone(), fetched_at: Instant::now() });
            }
            if let Some(notify) = self.inflight_spaces.lock().await.remove(&key) {
                notify.notify_waiters();
            }
            return res;
        }
    }

    async fn list_spaces(&self, req: SpaceListReq) -> Result<SpaceListPage, ChannelError> {
        let st = self.link.state();
        let (_, wp, _, _) = self.compute_runtime_state(&st).await;
        let caps = self.compute_capabilities(&st, wp).await;
        if !caps.audience.spec().is_some_and(|a| a.can_list_spaces) {
            return Err(ChannelError::capability_unsupported(
                CapabilityKey::Audience,
                caps.audience.gap_reason().cloned().unwrap_or(CapabilityGapReason::PlatformUnsupported),
            ));
        }
        let mut params = Map::new();
        if let Some(tok) = req.page_token {
            params.insert("cursor".to_string(), json!(tok));
        }
        if let Some(lim) = req.limit {
            params.insert("limit".to_string(), json!(lim.clamp(1, GATEWAY_CHATS_LIST_MAX)));
        }
        let page: ChatListPage = self.gw("chats.list", Value::Object(params)).await?;
        Ok(SpaceListPage {
            spaces: page.items.iter().map(map::space_metadata).collect(),
            next_page_token: page.next_cursor,
        })
    }

    async fn list_members(&self, req: MemberListReq) -> Result<MemberListPage, ChannelError> {
        let st = self.link.state();
        let (_, wp, _, _) = self.compute_runtime_state(&st).await;
        let caps = self.compute_capabilities(&st, wp).await;
        if !caps.audience.spec().is_some_and(|a| a.can_list_members) {
            return Err(ChannelError::capability_unsupported(
                CapabilityKey::Audience,
                caps.audience.gap_reason().cloned().unwrap_or(CapabilityGapReason::PlatformUnsupported),
            ));
        }
        let mut params = Map::new();
        params.insert("chat".to_string(), json!(req.space_id.as_str()));
        if let Some(tok) = req.page_token {
            params.insert("cursor".to_string(), json!(tok));
        }
        if let Some(lim) = req.limit {
            params.insert("limit".to_string(), json!(lim.clamp(1, GATEWAY_MEMBERS_MAX)));
        }
        let page: ChatMembersPage = match self.link.call("chats.members", Value::Object(params)).await {
            Ok(p) => p,
            Err(e) => return Err(self.gw_err_with(e, NotFoundKind::Space).await),
        };
        let members: Vec<_> = page.items.iter().map(map::space_member).collect();
        {
            let mut book = self.name_book.lock().await;
            for m in &members {
                if let Some(name) = m.principal.display_name.as_deref() {
                    book.record(m.principal.id.as_str(), name, NameResolutionSource::MemberScan);
                }
            }
        }
        Ok(MemberListPage { members, next_page_token: page.next_cursor, complete: page.complete.unwrap_or(false) })
    }

    async fn lookup_principals(&self, req: ProfileLookupReq) -> Result<ProfileLookupRes, ChannelError> {
        let max_ids = self.build_limits().clamped_to_ceiling().max_ids_per_call;
        if req.principals.len() > max_ids {
            return Err(ChannelError::limit_exceeded(
                ChannelErrorCode::InvalidRequest,
                "max_ids_per_call",
                max_ids as u64,
                Some(req.principals.len() as u64),
            ));
        }
        let st = self.link.state();
        let self_identity = st.identity.clone();
        let can_people = st.has_feature("org.v1") && st.has_scope("people.read");

        let mut resolved: HashMap<String, PrincipalRef> = HashMap::new();
        if let Some(ref me) = self_identity {
            resolved.insert(me.user.id.clone(), map::principal_ref(&me.user, None));
        }

        let mut missing_scopes = Vec::new();
        let need_remote: Vec<String> = req
            .principals
            .iter()
            .filter(|id| !resolved.contains_key(id.as_str()))
            .map(|id| id.as_str().to_string())
            .collect();

        if !need_remote.is_empty() {
            if can_people {
                match self.link.call::<People>("people.batch", json!({ "users": need_remote })).await {
                    Ok(people) => {
                        let mut book = self.name_book.lock().await;
                        for p in people.people {
                            let pref = map::principal_ref_with_source(&p.user, None, NameResolutionSource::Directory);
                            if let Some(name) = pref.display_name.as_deref() {
                                book.record(pref.id.as_str(), name, NameResolutionSource::Directory);
                            }
                            resolved.insert(pref.id.as_str().to_string(), pref);
                        }
                    }
                    Err(GwError::Rpc { code, .. })
                        if matches!(code.as_str(), "permission" | "missing_scope" | "forbidden") =>
                    {
                        missing_scopes.push(MissingScopeNotice {
                            scope_code: "people.read".to_string(),
                            purpose_code: "profile_lookup".to_string(),
                        });
                    }
                    Err(e) => return Err(self.gw_err(e).await),
                }
            } else {
                missing_scopes.push(MissingScopeNotice {
                    scope_code: "people.read".to_string(),
                    purpose_code: "profile_lookup".to_string(),
                });
            }
        }

        let principals = req.principals.iter().map(|id| resolved.get(id.as_str()).cloned()).collect();
        Ok(ProfileLookupRes { principals, missing_scopes })
    }

    async fn open_direct_space(&self, req: OpenDirectSpaceReq) -> Result<SpaceMetadata, ChannelError> {
        let (_, st, wp) = self.check_write_guard(&req.expected_sender, req.expected_mode).await?;
        let caps = self.compute_capabilities(&st, wp).await;
        if !caps.signals.spec().is_some_and(|s| s.can_open_direct_space) {
            return Err(ChannelError::capability_unsupported(
                CapabilityKey::Signals,
                caps.signals.gap_reason().cloned().unwrap_or(CapabilityGapReason::PlatformUnsupported),
            ));
        }
        let chat: Chat = self.gw("chats.open_direct", json!({ "peer": req.peer.as_str() })).await?;
        Ok(map::space_metadata(&chat))
    }

    async fn get_messages(&self, req: GetMessagesReq) -> Result<Vec<Option<MessageCreatedEvent>>, ChannelError> {
        let max_ids = self.build_limits().clamped_to_ceiling().max_ids_per_call;
        if req.locators.len() > max_ids {
            return Err(ChannelError::limit_exceeded(
                ChannelErrorCode::InvalidRequest,
                "max_ids_per_call",
                max_ids as u64,
                Some(req.locators.len() as u64),
            ));
        }
        let st = self.link.state();
        if !st.has_feature("im.v1") || !st.has_scope("messages.read") {
            let reason = if !st.has_feature("im.v1") {
                CapabilityGapReason::PlatformUnsupported
            } else {
                CapabilityGapReason::MissingPermission { scope_code: "messages.read".to_string() }
            };
            return Err(ChannelError::capability_unsupported(CapabilityKey::History, reason));
        }
        let self_id = st.identity.map(|i| i.user.id).unwrap_or_default();
        let mut out = Vec::with_capacity(req.locators.len());
        for loc in &req.locators {
            if !loc.is_valid() {
                return Err(ChannelError::invalid_field("locators", "invalid_message_locator"));
            }
            let Some(msg_id) = locator_primary_id(loc) else {
                out.push(None);
                continue;
            };
            match self.link.call::<GwMessage>("messages.get", json!({ "message": msg_id })).await {
                Ok(m) => {
                    let plugin_idem = if m.sender.id == self_id {
                        let (preview, _) = map::message_content(&m, &self_id);
                        self.idem.lock().await.lookup_plugin_echo(
                            &m.id,
                            m.platform_id.as_deref(),
                            &m.chat,
                            &preview.plain_fallback,
                        )
                    } else {
                        None
                    };
                    let origin =
                        map::resolve_actor_origin(&m.sender.id, &self_id, plugin_idem, map::is_system_message(&m));
                    out.push(Some(map::message_created(&m, &self_id, origin, true)));
                }
                Err(GwError::Rpc { code, .. }) if matches!(code.as_str(), "not_found" | "message_not_found") => {
                    out.push(None);
                }
                Err(e) => return Err(self.gw_err_with(e, NotFoundKind::Message).await),
            }
        }
        Ok(out)
    }

    async fn list_history(&self, req: HistoryReq) -> Result<HistoryPage, ChannelError> {
        let st = self.link.state();
        let (_, wp, _, _) = self.compute_runtime_state(&st).await;
        let caps = self.compute_capabilities(&st, wp).await;
        if !caps.history.spec().is_some_and(|h| h.supports_space_history) {
            return Err(ChannelError::capability_unsupported(
                CapabilityKey::History,
                caps.history.gap_reason().cloned().unwrap_or(CapabilityGapReason::PlatformUnsupported),
            ));
        }
        if !is_valid_opaque_id(req.space_id.as_str()) {
            return Err(ChannelError::invalid_field("space_id", "invalid_opaque_id"));
        }
        let max_lim = self.build_limits().clamped_to_ceiling().history_max_limit as u32;
        let limit = req.limit.clamp(1, max_lim.min(GATEWAY_HISTORY_MAX));
        let mut params = Map::new();
        params.insert("chat".to_string(), json!(req.space_id.as_str()));
        params.insert("limit".to_string(), json!(limit));
        if let Some(tok) = req.page_token {
            match req.order {
                HistoryOrder::Asc => {
                    params.insert("after".to_string(), json!(tok));
                }
                HistoryOrder::Desc => {
                    params.insert("before".to_string(), json!(tok));
                }
            }
        } else {
            match req.order {
                HistoryOrder::Asc => {
                    params.insert("at_ms".to_string(), json!(req.from_ms.as_i64().max(0)));
                    params.insert("at_direction".to_string(), json!("after"));
                }
                HistoryOrder::Desc => {
                    params.insert("at_ms".to_string(), json!(req.to_ms.as_i64().max(0)));
                    params.insert("at_direction".to_string(), json!("before"));
                }
            }
        }
        let page: GwHistoryPage = match self.link.call("messages.history", Value::Object(params)).await {
            Ok(p) => p,
            Err(e) => return Err(self.gw_err_with(e, NotFoundKind::Space).await),
        };
        let passed_window = match req.order {
            HistoryOrder::Asc => page.items.iter().any(|m| m.created_ms >= req.to_ms.as_i64()),
            HistoryOrder::Desc => page.items.iter().any(|m| m.created_ms < req.from_ms.as_i64()),
        };
        let self_id = st.identity.map(|i| i.user.id).unwrap_or_default();
        let mut messages: Vec<MessageCreatedEvent> = page
            .items
            .into_iter()
            .filter(|m| {
                !map::is_system_message(m) && m.created_ms >= req.from_ms.as_i64() && m.created_ms < req.to_ms.as_i64()
            })
            .map(|m| {
                let origin = if m.sender.id == self_id { ActorOrigin::SelfManual } else { ActorOrigin::Peer };
                map::message_created(&m, &self_id, origin, true)
            })
            .collect();
        match req.order {
            HistoryOrder::Asc => messages.sort_by_key(|m| m.created_at),
            HistoryOrder::Desc => messages.sort_by_key(|m| std::cmp::Reverse(m.created_at)),
        }
        let next_page_token = if passed_window {
            None
        } else {
            match req.order {
                HistoryOrder::Asc => page.next,
                HistoryOrder::Desc => page.prev,
            }
        };
        Ok(HistoryPage { messages, next_page_token, complete: true })
    }

    async fn list_thread_messages(&self, req: ThreadHistoryReq) -> Result<HistoryPage, ChannelError> {
        let st = self.link.state();
        let (_, wp, _, _) = self.compute_runtime_state(&st).await;
        let caps = self.compute_capabilities(&st, wp).await;
        if !caps.threads.spec().is_some_and(|t| t.supports_thread_history) {
            return Err(ChannelError::capability_unsupported(
                CapabilityKey::Threads,
                caps.threads.gap_reason().cloned().unwrap_or(CapabilityGapReason::PlatformUnsupported),
            ));
        }
        let max_lim = self.build_limits().clamped_to_ceiling().history_max_limit as u32;
        let limit = req.limit.clamp(1, max_lim.min(GATEWAY_HISTORY_MAX));
        let mut params = Map::new();
        params.insert("chat".to_string(), json!(req.space_id.as_str()));
        params.insert("thread".to_string(), json!(req.thread_id.as_str()));
        params.insert("limit".to_string(), json!(limit));
        if let Some(tok) = req.page_token {
            match req.order {
                HistoryOrder::Asc => {
                    params.insert("after".to_string(), json!(tok));
                }
                HistoryOrder::Desc => {
                    params.insert("before".to_string(), json!(tok));
                }
            }
        } else if req.order == HistoryOrder::Asc {
            params.insert("at_ms".to_string(), json!(0));
            params.insert("at_direction".to_string(), json!("after"));
        }
        let page: GwHistoryPage = match self.link.call("messages.history", Value::Object(params)).await {
            Ok(p) => p,
            Err(e) => return Err(self.gw_err_with(e, NotFoundKind::Thread).await),
        };
        let self_id = st.identity.map(|i| i.user.id).unwrap_or_default();
        let mut messages: Vec<MessageCreatedEvent> = page
            .items
            .into_iter()
            .filter(|m| !map::is_system_message(m))
            .map(|m| {
                let origin = if m.sender.id == self_id { ActorOrigin::SelfManual } else { ActorOrigin::Peer };
                map::message_created(&m, &self_id, origin, true)
            })
            .collect();
        match req.order {
            HistoryOrder::Asc => messages.sort_by_key(|m| m.created_at),
            HistoryOrder::Desc => messages.sort_by_key(|m| std::cmp::Reverse(m.created_at)),
        }
        let next_page_token = match req.order {
            HistoryOrder::Asc => page.next,
            HistoryOrder::Desc => page.prev,
        };
        Ok(HistoryPage { messages, next_page_token, complete: true })
    }

    async fn expand_forward(&self, req: ExpandForwardReq) -> Result<ForwardedBundle, ChannelError> {
        let st = self.link.state();
        let (_, wp, _, _) = self.compute_runtime_state(&st).await;
        let caps = self.compute_capabilities(&st, wp).await;
        if !caps.history.spec().is_some_and(|h| h.supports_forward_expand) {
            return Err(ChannelError::capability_unsupported(
                CapabilityKey::History,
                caps.history.gap_reason().cloned().unwrap_or(CapabilityGapReason::PlatformUnsupported),
            ));
        }
        #[derive(Deserialize)]
        struct GwForwardRes {
            #[serde(default)]
            title: Option<String>,
            #[serde(default)]
            item_count: Option<u32>,
            #[serde(default)]
            items: Vec<GwMessage>,
            #[serde(default)]
            native_url: Option<String>,
        }
        let res: GwForwardRes = self
            .gw(
                "messages.expand_forward",
                json!({
                    "chat": req.locator.space_id.as_str(),
                    "message": locator_primary_id(&req.locator),
                    "expand_ref": req.expand_ref.as_str(),
                }),
            )
            .await?;
        let self_id = st.identity.map(|i| i.user.id).unwrap_or_default();
        let items: Vec<steve_channel_api::ForwardedItem> = res
            .items
            .into_iter()
            .map(|m| {
                let (content, _) = map::message_content(&m, &self_id);
                steve_channel_api::ForwardedItem {
                    sender: map::principal_ref(&m.sender, None),
                    created_at: TimestampMs::new(m.created_ms),
                    content,
                }
            })
            .collect();
        let item_count = res.item_count.unwrap_or(items.len() as u32);
        Ok(ForwardedBundle {
            title: res.title,
            item_count,
            items,
            expand_ref: Some(req.expand_ref),
            native_url: res.native_url,
        })
    }

    async fn search_messages(&self, req: SearchReq) -> Result<HistoryPage, ChannelError> {
        let st = self.link.state();
        let (_, wp, _, _) = self.compute_runtime_state(&st).await;
        let caps = self.compute_capabilities(&st, wp).await;
        if !caps.history.spec().is_some_and(|h| h.supports_platform_search) {
            return Err(ChannelError::capability_unsupported(
                CapabilityKey::History,
                caps.history.gap_reason().cloned().unwrap_or(CapabilityGapReason::PlatformUnsupported),
            ));
        }
        let mut params = Map::new();
        params.insert("query".to_string(), json!(req.query));
        if let Some(sp) = &req.space_id {
            params.insert("chat".to_string(), json!(sp.as_str()));
        }
        if let Some(sender) = &req.sender {
            params.insert("senders".to_string(), json!([sender.as_str()]));
        }
        if let Some(from) = req.from_ms {
            params.insert("start_ms".to_string(), json!(from.as_i64()));
        }
        if let Some(to) = req.to_ms {
            params.insert("end_ms".to_string(), json!(to.as_i64()));
        }
        params.insert("limit".to_string(), json!(req.limit.clamp(1, 50)));
        if let Some(tok) = req.page_token {
            params.insert("cursor".to_string(), json!(tok));
        }

        #[derive(Deserialize)]
        struct GwSearchItem {
            #[serde(default)]
            message: Option<String>,
            #[serde(default)]
            id: Option<String>,
            #[serde(default)]
            chat: Option<String>,
            #[serde(default)]
            sender: Option<String>,
            #[serde(default)]
            sender_name: Option<String>,
            #[serde(default)]
            snippet: Option<String>,
            #[serde(default)]
            created_ms: Option<i64>,
        }
        #[derive(Deserialize)]
        struct GwSearchRes {
            #[serde(default)]
            items: Vec<GwSearchItem>,
            #[serde(default)]
            cursor: Option<String>,
        }

        let res: GwSearchRes = self.gw("search.messages", Value::Object(params)).await?;
        let self_id = st.identity.map(|i| i.user.id).unwrap_or_default();
        let mut messages = Vec::new();
        for hit in res.items {
            let Some(msg_id) = hit.message.or(hit.id).filter(|s| is_valid_opaque_id(s)) else {
                continue;
            };
            let space_id = hit
                .chat
                .filter(|s| is_valid_opaque_id(s))
                .or_else(|| req.space_id.as_ref().map(|s| s.as_str().to_string()))
                .unwrap_or_default();
            if !is_valid_opaque_id(&space_id) {
                continue;
            }
            // Prefer hydrating full message via `messages.get` when available; fall back to search hit.
            if let Ok(full) = self.link.call::<GwMessage>("messages.get", json!({ "message": msg_id })).await {
                let origin = if full.sender.id == self_id { ActorOrigin::SelfManual } else { ActorOrigin::Peer };
                messages.push(map::message_created(&full, &self_id, origin, true));
            } else {
                let sender_id = hit.sender.unwrap_or_else(|| "unknown".to_string());
                let origin = if sender_id == self_id { ActorOrigin::SelfManual } else { ActorOrigin::Peer };
                let sender = PrincipalRef::human(sender_id, hit.sender_name.unwrap_or_else(|| "User".to_string()));
                messages.push(MessageCreatedEvent {
                    locator: MessageLocator::from_source(space_id, msg_id),
                    thread_id: None,
                    root_locator: None,
                    reply_to: None,
                    sender,
                    actor_origin: origin,
                    content: steve_channel_api::MessageContent::plain(
                        hit.snippet.filter(|s| !s.trim().is_empty()).unwrap_or_else(|| req.query.clone()),
                    ),
                    created_at: hit.created_ms.map(TimestampMs::new).unwrap_or_else(TimestampMs::now_utc),
                    edited_at: None,
                    mentions_self: false,
                    is_backfill: true,
                    reactions: Vec::new(),
                    deleted: None,
                });
            }
        }
        Ok(HistoryPage { messages, next_page_token: res.cursor, complete: true })
    }

    async fn send_message(&self, req: SendMessageReq) -> Result<MessageReceipt, ChannelError> {
        let (_, st, wp) = self.check_write_guard(&req.expected_sender, req.expected_mode).await?;
        if !is_valid_idempotency_key(req.idempotency_key.as_str()) {
            return Err(ChannelError::invalid_field("idempotency_key", "invalid_format"));
        }
        if !is_valid_opaque_id(req.target.space_id.as_str()) {
            return Err(ChannelError::invalid_field("target.space_id", "invalid_opaque_id"));
        }
        if !st.has_feature("im.v1") || !st.has_scope("messages.send") {
            let reason = if !st.has_feature("im.v1") {
                CapabilityGapReason::PlatformUnsupported
            } else {
                CapabilityGapReason::MissingPermission { scope_code: "messages.send".to_string() }
            };
            return Err(ChannelError::capability_unsupported(CapabilityKey::ReplyQuote, reason));
        }

        let caps = self.compute_capabilities(&st, wp).await;
        match &req.target.thread {
            ThreadTarget::MainTimeline => {}
            ThreadTarget::StartFromMessage { .. } | ThreadTarget::Existing { .. } => {
                if !caps.threads.spec().is_some_and(|t| t.can_start_from_message) {
                    return Err(ChannelError::capability_unsupported(
                        CapabilityKey::Threads,
                        caps.threads.gap_reason().cloned().unwrap_or(CapabilityGapReason::PlatformUnsupported),
                    ));
                }
            }
            ThreadTarget::CreateTopic { .. } => {
                return Err(ChannelError::capability_unsupported(
                    CapabilityKey::Threads,
                    CapabilityGapReason::PlatformUnsupported,
                ));
            }
        }
        if req.target.reply_to.is_some() && !caps.reply_quote.spec().is_some_and(|r| r.supports_outbound_quote) {
            return Err(ChannelError::capability_unsupported(
                CapabilityKey::ReplyQuote,
                caps.reply_quote.gap_reason().cloned().unwrap_or(CapabilityGapReason::PlatformUnsupported),
            ));
        }

        let rendered = map::render_outbound_content(&req.content, &self.build_limits())?;
        let payload_hash = IdemStore::hash_payload("send", &(&req.target, &req.content, req.silent));
        if let IdemCheck::Replay(StoredReceipt::Send(receipt)) =
            self.idem.lock().await.check(&req.idempotency_key, "send", &payload_hash)?
        {
            return Ok(receipt);
        }

        let (method, mut params) = build_send_rpc(&req.target)?;
        if caps.cards.spec().is_some_and(|c| c.can_send_outbound)
            && let Some(steve_channel_api::ContentBlock::Card { card }) = req.content.blocks.first()
        {
            params.insert("card".to_string(), crate::cards::render_semantic_card(card));
            params.insert("msg_type".to_string(), json!("interactive"));
        } else {
            map::attach_outbound_body(&mut params, &rendered, true);
        }
        params.insert("idempotency_key".to_string(), json!(gateway_idempotency_key(req.idempotency_key.as_str())));
        params.insert("expected_sender".to_string(), json!(req.expected_sender.as_str()));

        #[derive(Deserialize)]
        struct GwSendRes {
            id: String,
            #[serde(default, alias = "om")]
            platform_id: Option<String>,
            #[serde(default)]
            thread: Option<String>,
            #[serde(default)]
            created_ms: Option<i64>,
            #[serde(default)]
            native_url: Option<String>,
        }

        let space_str = req.target.space_id.as_str().to_string();
        let plain_sig = req.content.plain_fallback.clone();
        self.pacer.lock().await.check_ready(Instant::now())?;
        self.idem.lock().await.begin_inflight_send(&space_str, &plain_sig, req.idempotency_key.clone());

        let gw_res = self.link.call::<GwSendRes>(method, Value::Object(params)).await;
        let res = match gw_res {
            Ok(v) => {
                self.pacer.lock().await.record_success();
                v
            }
            Err(e) => {
                self.idem.lock().await.end_inflight_send(&space_str, &plain_sig, &req.idempotency_key);
                let mapped = self.gw_err_with(e, NotFoundKind::Space).await;
                self.pacer.lock().await.record_error(&mapped, Instant::now());
                return Err(mapped);
            }
        };

        let mut degradations = rendered.degradations;
        if req.target.broadcast_to_space
            && !degradations.contains(&steve_channel_api::DegradationCode::BroadcastIgnored)
        {
            degradations.push(steve_channel_api::DegradationCode::BroadcastIgnored);
        }

        let thread_id = res.thread.as_deref().filter(|s| is_valid_opaque_id(s)).map(ThreadId::from).or_else(|| {
            match &req.target.thread {
                ThreadTarget::Existing { thread_id } => Some(thread_id.clone()),
                ThreadTarget::StartFromMessage { locator } => locator_primary_id(locator).map(ThreadId::from),
                _ => None,
            }
        });
        let receipt = MessageReceipt {
            locator: MessageLocator {
                space_id: req.target.space_id.clone(),
                source_id: Some(MessageSourceId::from(res.id)),
                platform_id: res.platform_id.as_deref().filter(|s| is_valid_opaque_id(s)).map(PlatformMessageId::from),
            },
            thread_id,
            sent_at: res.created_ms.map(TimestampMs::new).unwrap_or_else(TimestampMs::now_utc),
            native_url: res.native_url,
            degradations,
        };
        {
            let mut idem = self.idem.lock().await;
            idem.record(&req.idempotency_key, "send", payload_hash, StoredReceipt::Send(receipt.clone()));
            idem.end_inflight_send(&space_str, &plain_sig, &req.idempotency_key);
        }
        Ok(receipt)
    }

    async fn edit_message(&self, req: EditMessageReq) -> Result<EditReceipt, ChannelError> {
        let (_, st, wp) = self.check_write_guard(&req.expected_sender, req.expected_mode).await?;
        let caps = self.compute_capabilities(&st, wp).await;
        if !caps.editing.spec().is_some_and(|e| e.can_edit_text) {
            return Err(ChannelError::capability_unsupported(
                CapabilityKey::Editing,
                caps.editing.gap_reason().cloned().unwrap_or(CapabilityGapReason::PlatformUnsupported),
            ));
        }
        if !is_valid_idempotency_key(req.idempotency_key.as_str()) {
            return Err(ChannelError::invalid_field("idempotency_key", "invalid_format"));
        }
        let Some(msg_id) = locator_primary_id(&req.target) else {
            return Err(ChannelError::invalid_field("target", "invalid_message_locator"));
        };
        let rendered = map::render_outbound_content(&req.content, &self.build_limits())?;
        let payload_hash = IdemStore::hash_payload("edit", &(&req.target, &req.content));
        if let IdemCheck::Replay(StoredReceipt::Edit(receipt)) =
            self.idem.lock().await.check(&req.idempotency_key, "edit", &payload_hash)?
        {
            return Ok(receipt);
        }

        let mut params = Map::new();
        params.insert("message".to_string(), json!(msg_id));
        map::attach_outbound_body(&mut params, &rendered, false);
        params.insert("expected_sender".to_string(), json!(req.expected_sender.as_str()));

        #[derive(Deserialize)]
        struct GwEditRes {
            #[serde(default)]
            edited_ms: Option<i64>,
            #[serde(default)]
            revision: Option<u32>,
        }
        let res: GwEditRes = match self.link.call("messages.edit", Value::Object(params)).await {
            Ok(v) => v,
            Err(e) => return Err(self.gw_err_with(e, NotFoundKind::Message).await),
        };
        let receipt = EditReceipt {
            locator: req.target,
            edited_at: res.edited_ms.map(TimestampMs::new).unwrap_or_else(TimestampMs::now_utc),
            revision: res.revision,
            degradations: rendered.degradations,
        };
        self.idem.lock().await.record(&req.idempotency_key, "edit", payload_hash, StoredReceipt::Edit(receipt.clone()));
        Ok(receipt)
    }

    async fn delete_message(&self, req: DeleteMessageReq) -> Result<(), ChannelError> {
        let (_, st, wp) = self.check_write_guard(&req.expected_sender, req.expected_mode).await?;
        let caps = self.compute_capabilities(&st, wp).await;
        if !caps.deletion.spec().is_some_and(|d| d.can_delete_own_messages) {
            return Err(ChannelError::capability_unsupported(
                CapabilityKey::Deletion,
                caps.deletion.gap_reason().cloned().unwrap_or(CapabilityGapReason::PlatformUnsupported),
            ));
        }
        if !is_valid_idempotency_key(req.idempotency_key.as_str()) {
            return Err(ChannelError::invalid_field("idempotency_key", "invalid_format"));
        }
        let Some(msg_id) = locator_primary_id(&req.target) else {
            return Err(ChannelError::invalid_field("target", "invalid_message_locator"));
        };
        let payload_hash = IdemStore::hash_payload("delete", &req.target);
        if let IdemCheck::Replay(StoredReceipt::Delete) =
            self.idem.lock().await.check(&req.idempotency_key, "delete", &payload_hash)?
        {
            return Ok(());
        }
        match self.link.call::<Value>("messages.recall", json!({ "message": msg_id })).await {
            Ok(_) => {
                self.idem.lock().await.record(&req.idempotency_key, "delete", payload_hash, StoredReceipt::Delete);
                Ok(())
            }
            Err(e) => Err(self.gw_err_with(e, NotFoundKind::Message).await),
        }
    }

    async fn mutate_reaction(&self, req: ReactionReq) -> Result<Option<ReactionReceipt>, ChannelError> {
        let (_, st, wp) = self.check_write_guard(&req.expected_sender, req.expected_mode).await?;
        let caps = self.compute_capabilities(&st, wp).await;
        if !caps.reactions.spec().is_some_and(|r| r.can_add_remove_reactions) {
            return Err(ChannelError::capability_unsupported(
                CapabilityKey::Reactions,
                caps.reactions.gap_reason().cloned().unwrap_or(CapabilityGapReason::PlatformUnsupported),
            ));
        }
        if !is_valid_idempotency_key(req.idempotency_key.as_str()) {
            return Err(ChannelError::invalid_field("idempotency_key", "invalid_format"));
        }
        let Some(msg_id) = locator_primary_id(&req.target) else {
            return Err(ChannelError::invalid_field("target", "invalid_message_locator"));
        };
        let lark_emoji = emoji::reaction_value_to_lark_key(&req.reaction)?;
        let payload_hash = IdemStore::hash_payload("reaction", &(&req.target, req.op, &lark_emoji));
        if let IdemCheck::Replay(StoredReceipt::Reaction(receipt)) =
            self.idem.lock().await.check(&req.idempotency_key, "reaction", &payload_hash)?
        {
            return Ok(receipt);
        }

        let method = match req.op {
            ReactionOp::Add => "reactions.add",
            ReactionOp::Remove => "reactions.remove",
        };
        let params = json!({ "message": msg_id, "emoji": lark_emoji });

        let val = match self.link.call::<Value>(method, params).await {
            Ok(v) => v,
            Err(e) => return Err(self.gw_err_with(e, NotFoundKind::Message).await),
        };
        let receipt = match req.op {
            ReactionOp::Add => {
                let rid = val
                    .get("reaction_id")
                    .or_else(|| val.get("reaction"))
                    .or_else(|| val.get("id"))
                    .and_then(Value::as_str)
                    .filter(|s| is_valid_opaque_id(s))
                    .map(ReactionId::from)
                    .unwrap_or_else(|| ReactionId::from(format!("{msg_id}:{lark_emoji}")));
                Some(ReactionReceipt { reaction_id: rid })
            }
            ReactionOp::Remove => None,
        };
        self.idem.lock().await.record(
            &req.idempotency_key,
            "reaction",
            payload_hash,
            StoredReceipt::Reaction(receipt.clone()),
        );
        Ok(receipt)
    }

    async fn mark_read(&self, req: MarkReadReq) -> Result<(), ChannelError> {
        let _ = self.check_write_guard(&req.expected_sender, req.expected_mode).await?;
        Err(ChannelError::capability_unsupported(CapabilityKey::ReadState, CapabilityGapReason::PlatformUnsupported))
    }

    async fn send_typing(&self, req: TypingReq) -> Result<(), ChannelError> {
        let _ = self.check_write_guard(&req.expected_sender, req.expected_mode).await?;
        Err(ChannelError::capability_unsupported(CapabilityKey::Signals, CapabilityGapReason::PlatformUnsupported))
    }

    async fn ack_interaction(&self, interaction_id: &InteractionId, ack: InteractionAck) -> Result<(), ChannelError> {
        let st = self.link.state();
        let (_, wp, _, _) = self.compute_runtime_state(&st).await;
        let caps = self.compute_capabilities(&st, wp).await;
        if !caps.interactivity.is_usable() {
            return Err(ChannelError::capability_unsupported(
                CapabilityKey::Interactivity,
                caps.interactivity.gap_reason().cloned().unwrap_or(CapabilityGapReason::ModeUnsupported),
            ));
        }
        self.live_turns.ack_interaction(interaction_id, ack).await
    }

    async fn open_turn(&self, req: OpenTurnReq) -> Result<TurnHandle, ChannelError> {
        let (_, st, wp) = self.check_write_guard(&req.expected_sender, req.expected_mode).await?;
        let caps = self.compute_capabilities(&st, wp).await;
        if !caps.live_turn.is_usable() {
            return Err(ChannelError::capability_unsupported(
                CapabilityKey::LiveTurn,
                caps.live_turn.gap_reason().cloned().unwrap_or(CapabilityGapReason::ModeUnsupported),
            ));
        }
        req.validate()?;
        let payload_hash = IdemStore::hash_payload("turn_open", &(&req.turn_id, &req.target, req.can_stop));
        if let IdemCheck::Replay(StoredReceipt::TurnOpen(handle)) =
            self.idem.lock().await.check(&req.idempotency_key, "turn_open", &payload_hash)?
        {
            return Ok(handle);
        }
        let handle = self.live_turns.open_turn(&req).await?;
        self.idem.lock().await.record(
            &req.idempotency_key,
            "turn_open",
            payload_hash,
            StoredReceipt::TurnOpen(handle.clone()),
        );
        Ok(handle)
    }

    async fn push_turn_event(&self, req: TurnEventReq) -> Result<(), ChannelError> {
        let st = self.link.state();
        let (_, wp, _, _) = self.compute_runtime_state(&st).await;
        let caps = self.compute_capabilities(&st, wp).await;
        if !caps.live_turn.is_usable() {
            return Err(ChannelError::capability_unsupported(
                CapabilityKey::LiveTurn,
                caps.live_turn.gap_reason().cloned().unwrap_or(CapabilityGapReason::ModeUnsupported),
            ));
        }
        self.live_turns.push_turn_event(&req).await
    }

    async fn close_turn(&self, req: CloseTurnReq) -> Result<TurnReceipt, ChannelError> {
        let (_, st, wp) = self.check_write_guard(&req.expected_sender, req.expected_mode).await?;
        let caps = self.compute_capabilities(&st, wp).await;
        if !caps.live_turn.is_usable() {
            return Err(ChannelError::capability_unsupported(
                CapabilityKey::LiveTurn,
                caps.live_turn.gap_reason().cloned().unwrap_or(CapabilityGapReason::ModeUnsupported),
            ));
        }
        if !is_valid_idempotency_key(req.idempotency_key.as_str()) {
            return Err(ChannelError::invalid_field("idempotency_key", "invalid_format"));
        }
        let payload_hash = IdemStore::hash_payload("turn_close", &(&req.turn_id, req.status, &req.final_markdown));
        if let IdemCheck::Replay(StoredReceipt::TurnClose(receipt)) =
            self.idem.lock().await.check(&req.idempotency_key, "turn_close", &payload_hash)?
        {
            return Ok(receipt);
        }
        let receipt = self.live_turns.close_turn(&req).await?;
        self.idem.lock().await.record(
            &req.idempotency_key,
            "turn_close",
            payload_hash,
            StoredReceipt::TurnClose(receipt.clone()),
        );
        Ok(receipt)
    }

    async fn prompt_approval(&self, req: PromptApprovalReq) -> Result<MessageReceipt, ChannelError> {
        let (_, st, wp) = self.check_write_guard(&req.expected_sender, req.expected_mode).await?;
        let caps = self.compute_capabilities(&st, wp).await;
        if !caps.live_turn.spec().is_some_and(|lt| lt.supports_approval_prompt) {
            return Err(ChannelError::capability_unsupported(
                CapabilityKey::LiveTurn,
                caps.live_turn.gap_reason().cloned().unwrap_or(CapabilityGapReason::ModeUnsupported),
            ));
        }
        if !is_valid_idempotency_key(req.idempotency_key.as_str()) {
            return Err(ChannelError::invalid_field("idempotency_key", "invalid_format"));
        }
        let payload_hash = IdemStore::hash_payload("prompt_approval", &(&req.request_id, &req.tool_name, &req.reason));
        if let IdemCheck::Replay(StoredReceipt::Prompt(receipt)) =
            self.idem.lock().await.check(&req.idempotency_key, "prompt_approval", &payload_hash)?
        {
            return Ok(receipt);
        }
        let receipt = self.live_turns.prompt_approval(&req).await?;
        self.idem.lock().await.record(
            &req.idempotency_key,
            "prompt_approval",
            payload_hash,
            StoredReceipt::Prompt(receipt.clone()),
        );
        Ok(receipt)
    }

    async fn settle_approval(&self, req: SettleApprovalReq) -> Result<EditReceipt, ChannelError> {
        let (_, st, wp) = self.check_write_guard(&req.expected_sender, req.expected_mode).await?;
        let caps = self.compute_capabilities(&st, wp).await;
        if !caps.live_turn.spec().is_some_and(|lt| lt.supports_approval_prompt) {
            return Err(ChannelError::capability_unsupported(
                CapabilityKey::LiveTurn,
                caps.live_turn.gap_reason().cloned().unwrap_or(CapabilityGapReason::ModeUnsupported),
            ));
        }
        if !is_valid_idempotency_key(req.idempotency_key.as_str()) {
            return Err(ChannelError::invalid_field("idempotency_key", "invalid_format"));
        }
        let payload_hash = IdemStore::hash_payload("settle_approval", &(&req.request_id, req.outcome, &req.target));
        if let IdemCheck::Replay(StoredReceipt::Settle(receipt)) =
            self.idem.lock().await.check(&req.idempotency_key, "settle_approval", &payload_hash)?
        {
            return Ok(receipt);
        }
        let receipt = self.live_turns.settle_approval(&req).await?;
        self.idem.lock().await.record(
            &req.idempotency_key,
            "settle_approval",
            payload_hash,
            StoredReceipt::Settle(receipt.clone()),
        );
        Ok(receipt)
    }

    async fn prompt_human_input(&self, req: PromptHumanInputReq) -> Result<MessageReceipt, ChannelError> {
        let (_, st, wp) = self.check_write_guard(&req.expected_sender, req.expected_mode).await?;
        let caps = self.compute_capabilities(&st, wp).await;
        if !caps.live_turn.spec().is_some_and(|lt| lt.supports_human_input_form) {
            return Err(ChannelError::capability_unsupported(
                CapabilityKey::LiveTurn,
                caps.live_turn.gap_reason().cloned().unwrap_or(CapabilityGapReason::ModeUnsupported),
            ));
        }
        req.validate()?;
        let payload_hash = IdemStore::hash_payload("prompt_input", &(&req.request_id, &req.questions));
        if let IdemCheck::Replay(StoredReceipt::Prompt(receipt)) =
            self.idem.lock().await.check(&req.idempotency_key, "prompt_input", &payload_hash)?
        {
            return Ok(receipt);
        }
        let receipt = self.live_turns.prompt_human_input(&req).await?;
        self.idem.lock().await.record(
            &req.idempotency_key,
            "prompt_input",
            payload_hash,
            StoredReceipt::Prompt(receipt.clone()),
        );
        Ok(receipt)
    }

    async fn settle_human_input(&self, req: SettleHumanInputReq) -> Result<EditReceipt, ChannelError> {
        let (_, st, wp) = self.check_write_guard(&req.expected_sender, req.expected_mode).await?;
        let caps = self.compute_capabilities(&st, wp).await;
        if !caps.live_turn.spec().is_some_and(|lt| lt.supports_human_input_form) {
            return Err(ChannelError::capability_unsupported(
                CapabilityKey::LiveTurn,
                caps.live_turn.gap_reason().cloned().unwrap_or(CapabilityGapReason::ModeUnsupported),
            ));
        }
        if !is_valid_idempotency_key(req.idempotency_key.as_str()) {
            return Err(ChannelError::invalid_field("idempotency_key", "invalid_format"));
        }
        let payload_hash = IdemStore::hash_payload("settle_input", &(&req.request_id, req.outcome, &req.target));
        if let IdemCheck::Replay(StoredReceipt::Settle(receipt)) =
            self.idem.lock().await.check(&req.idempotency_key, "settle_input", &payload_hash)?
        {
            return Ok(receipt);
        }
        let receipt = self.live_turns.settle_human_input(&req).await?;
        self.idem.lock().await.record(
            &req.idempotency_key,
            "settle_input",
            payload_hash,
            StoredReceipt::Settle(receipt.clone()),
        );
        Ok(receipt)
    }

    async fn send_proactive_notify(&self, req: ProactiveNotifyReq) -> Result<MessageReceipt, ChannelError> {
        let (_, st, wp) = self.check_write_guard(&req.expected_sender, req.expected_mode).await?;
        let caps = self.compute_capabilities(&st, wp).await;
        if !caps.live_turn.spec().is_some_and(|lt| lt.supports_proactive_notify) {
            return Err(ChannelError::capability_unsupported(
                CapabilityKey::LiveTurn,
                caps.live_turn.gap_reason().cloned().unwrap_or(CapabilityGapReason::ModeUnsupported),
            ));
        }
        req.validate()?;
        let payload_hash = IdemStore::hash_payload("proactive_notify", &(&req.target, req.kind, &req.summary));
        if let IdemCheck::Replay(StoredReceipt::Notify(receipt)) =
            self.idem.lock().await.check(&req.idempotency_key, "proactive_notify", &payload_hash)?
        {
            return Ok(receipt);
        }
        let receipt = self.live_turns.send_proactive_notify(&req).await?;
        self.idem.lock().await.record(
            &req.idempotency_key,
            "proactive_notify",
            payload_hash,
            StoredReceipt::Notify(receipt.clone()),
        );
        Ok(receipt)
    }

    async fn download_media(&self, req: MediaDownloadReq) -> Result<MediaPayload, ChannelError> {
        const CHAT_AVATAR_REF_PREFIX: &str = "a.c.";
        const USER_AVATAR_REF_PREFIX: &str = "a.u.";

        if !is_valid_opaque_id(req.asset_id.as_str()) {
            return Err(ChannelError::invalid_field("asset_id", "invalid_opaque_id"));
        }
        let st = self.link.state();
        let asset_str = req.asset_id.as_str();
        let is_avatar_ref =
            asset_str.starts_with(CHAT_AVATAR_REF_PREFIX) || asset_str.starts_with(USER_AVATAR_REF_PREFIX);
        let forbidden_scope = if asset_str.starts_with(CHAT_AVATAR_REF_PREFIX) {
            if !st.has_scope("chats.read") {
                return Err(ChannelError::missing_permission("chats.read"));
            }
            "chats.read"
        } else if asset_str.starts_with(USER_AVATAR_REF_PREFIX) {
            if !(st.has_scope("chats.read") || st.has_scope("messages.read") || st.has_scope("people.read")) {
                return Err(ChannelError::missing_permission("chats.read"));
            }
            "chats.read"
        } else {
            let (_, wp, _, _) = self.compute_runtime_state(&st).await;
            let caps = self.compute_capabilities(&st, wp).await;
            if !caps.attachments.is_usable() {
                return Err(ChannelError::capability_unsupported(
                    CapabilityKey::Attachments,
                    caps.attachments.gap_reason().cloned().unwrap_or(CapabilityGapReason::PlatformUnsupported),
                ));
            }
            "messages.read"
        };
        let limit = req.max_bytes.min(DEFAULT_MAX_ATTACHMENT_BYTES);
        let url = self
            .settings
            .gateway
            .media
            .join(asset_str)
            .map_err(|_| ChannelError::invalid_field("asset_id", "invalid_url_segment"))?;

        let resp = self
            .http
            .get(url)
            .header("Authorization", format!("Bearer {}", self.settings.gateway_token.as_str()))
            .send()
            .await
            .map_err(|e| {
                if e.is_timeout() {
                    ChannelError::simple(
                        ChannelErrorCode::NetworkTimeout,
                        RetryDirective::Backoff,
                        ErrorScope::Operation,
                    )
                } else {
                    ChannelError::simple(
                        ChannelErrorCode::UpstreamUnavailable,
                        RetryDirective::Backoff,
                        ErrorScope::Connection,
                    )
                }
            })?;

        match resp.status().as_u16() {
            200 => {}
            401 => {
                return Err(ChannelError::simple(
                    ChannelErrorCode::AuthRevoked,
                    RetryDirective::Never,
                    ErrorScope::Connection,
                ));
            }
            403 => return Err(ChannelError::missing_permission(forbidden_scope)),
            404 => {
                return Err(ChannelError::simple(
                    ChannelErrorCode::MessageNotFound,
                    RetryDirective::Never,
                    ErrorScope::Operation,
                ));
            }
            413 => {
                return Err(ChannelError::limit_exceeded(ChannelErrorCode::ContentTooLarge, "max_bytes", limit, None));
            }
            429 => return Err(ChannelError::rate_limited(None)),
            _ => {
                return Err(ChannelError::simple(
                    ChannelErrorCode::UpstreamUnavailable,
                    RetryDirective::Backoff,
                    ErrorScope::Operation,
                ));
            }
        }

        if let Some(cl) = resp.content_length()
            && cl > limit
        {
            return Err(ChannelError::limit_exceeded(ChannelErrorCode::ContentTooLarge, "max_bytes", limit, Some(cl)));
        }

        let mime = resp
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string)
            .unwrap_or_else(|| "application/octet-stream".to_string());

        let mut bytes = Vec::new();
        let mut hasher = Sha256::new();
        let mut stream = resp.bytes_stream();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|_| {
                ChannelError::simple(
                    ChannelErrorCode::UpstreamUnavailable,
                    RetryDirective::Backoff,
                    ErrorScope::Operation,
                )
            })?;
            let new_len = bytes.len() as u64 + chunk.len() as u64;
            if new_len > limit {
                return Err(ChannelError::limit_exceeded(
                    ChannelErrorCode::ContentTooLarge,
                    "max_bytes",
                    limit,
                    Some(new_len),
                ));
            }
            hasher.update(&chunk);
            bytes.extend_from_slice(&chunk);
        }
        let mime = if is_avatar_ref {
            let Some(sniffed) = sniff_raster_avatar_mime(&bytes) else {
                return Err(ChannelError::simple(
                    ChannelErrorCode::AttachmentInvalid,
                    RetryDirective::Never,
                    ErrorScope::Operation,
                ));
            };
            sniffed.to_string()
        } else {
            mime
        };
        Ok(MediaPayload { bytes, mime, sha256_hex: hex::encode(hasher.finalize()) })
    }

    async fn upload_media(&self, req: MediaUploadReq) -> Result<MediaUploadRes, ChannelError> {
        let (_, st, wp) = self.check_write_guard(&req.expected_sender, req.expected_mode).await?;
        let caps = self.compute_capabilities(&st, wp).await;
        let can_upload = caps.attachments.spec().is_some_and(|a| a.writable_kinds.contains(&req.kind));
        if !can_upload {
            return Err(ChannelError::capability_unsupported(
                CapabilityKey::Attachments,
                caps.attachments.gap_reason().cloned().unwrap_or(CapabilityGapReason::PlatformUnsupported),
            ));
        }
        if req.bytes.len() as u64 > DEFAULT_MAX_ATTACHMENT_BYTES {
            return Err(ChannelError::limit_exceeded(
                ChannelErrorCode::ContentTooLarge,
                "max_upload_bytes",
                DEFAULT_MAX_ATTACHMENT_BYTES,
                Some(req.bytes.len() as u64),
            ));
        }
        let sha256_hex = hex::encode(Sha256::digest(&req.bytes));
        let size_bytes = req.bytes.len() as u64;
        let default_name = match req.kind {
            MediaKind::Image => "upload.png",
            _ => "upload.bin",
        };
        let upload_name = req.name.as_deref().map(str::trim).filter(|s| !s.is_empty()).unwrap_or(default_name);
        let resp = self
            .http
            .put(self.settings.gateway.uploads.clone())
            .query(&[("name", upload_name)])
            .header("Authorization", format!("Bearer {}", self.settings.gateway_token.as_str()))
            .header("Content-Type", &req.mime)
            .body(req.bytes)
            .send()
            .await
            .map_err(|_| {
                ChannelError::simple(
                    ChannelErrorCode::UpstreamUnavailable,
                    RetryDirective::Backoff,
                    ErrorScope::Operation,
                )
            })?;
        if !resp.status().is_success() {
            return Err(ChannelError::simple(
                ChannelErrorCode::UpstreamUnavailable,
                RetryDirective::Backoff,
                ErrorScope::Operation,
            ));
        }
        #[derive(Deserialize)]
        struct GwUploadRes {
            #[serde(alias = "upload_ref", alias = "ref")]
            asset_id: String,
        }
        let parsed: GwUploadRes = resp.json().await.map_err(|_| {
            ChannelError::simple(ChannelErrorCode::InternalError, RetryDirective::Never, ErrorScope::Operation)
        })?;
        if !is_valid_opaque_id(&parsed.asset_id) {
            return Err(ChannelError::simple(
                ChannelErrorCode::InternalError,
                RetryDirective::Never,
                ErrorScope::Operation,
            ));
        }
        Ok(MediaUploadRes { asset_id: AssetId::from(parsed.asset_id), sha256_hex, size_bytes })
    }

    async fn profile_call(&self, req: ProfileCallReq) -> Result<ProfileCallRes, ChannelError> {
        let args: Value = serde_json::to_value(&req.arguments)
            .map_err(|_| ChannelError::invalid_field("arguments", "invalid_json"))?;
        if !args.is_object() && !args.is_null() {
            return Err(ChannelError::invalid_field("arguments", "expected_object"));
        }
        let result_val = self.dispatch_profile(&req.profile, &req.method, &args).await?;
        let raw_str = serde_json::to_string(&result_val).map_err(|_| {
            ChannelError::simple(ChannelErrorCode::InternalError, RetryDirective::Never, ErrorScope::Operation)
        })?;
        let result = RawJson::from_str(&raw_str).map_err(|_| {
            ChannelError::simple(ChannelErrorCode::InternalError, RetryDirective::Never, ErrorScope::Operation)
        })?;
        Ok(ProfileCallRes { result })
    }

    async fn directory_self_context(&self) -> Result<DirectorySelfContext, ChannelError> {
        let identity = self.wait_for_identity().await?;
        let st = self.link.state();
        let (_, wp, _, _) = self.compute_runtime_state(&st).await;
        let tenant = self.classify_tenant(&identity, &st);
        let caps = self.compute_capabilities(&st, wp).await;
        let Some(spec) = caps.directory.spec().filter(|d| d.supports_self_context).cloned() else {
            return Err(ChannelError::capability_unsupported(
                CapabilityKey::Directory,
                caps.directory.gap_reason().cloned().unwrap_or(CapabilityGapReason::PlatformUnsupported),
            ));
        };

        let self_profile = self.fetch_self_org_profile(&identity, &st, &tenant).await.unwrap_or_else(|| {
            OrgMemberProfile { department_chain: Vec::new(), title: None, manager_id: None, active: true }
        });

        let mut manager_chain = Vec::new();
        let mut direct_reports = Vec::new();
        if spec.provides_reporting_line {
            let mut visited = HashSet::new();
            visited.insert(identity.user.id.clone());
            if let Ok(line) =
                self.link.call::<GwOrgReportLine>("org.report_line", json!({ "user": identity.user.id })).await
            {
                let mut book = self.name_book.lock().await;
                for entry in line.chain {
                    if manager_chain.len() >= MAX_REPORTING_CHAIN_HOPS {
                        break;
                    }
                    let Some(person) = entry.person else { continue };
                    let Some(rec) = map::org_person_record(&person, tenant.tenant_key.as_ref()) else { continue };
                    if !visited.insert(rec.principal.id.as_str().to_string()) {
                        continue;
                    }
                    if let Some(name) = rec.principal.display_name.as_deref() {
                        book.record(rec.principal.id.as_str(), name, NameResolutionSource::Directory);
                    }
                    manager_chain.push(rec);
                }
            }

            if let Ok(reports) =
                self.link.call::<GwOrgReports>("org.reports", json!({ "user": identity.user.id })).await
            {
                let mut seen_reports = HashSet::new();
                seen_reports.insert(identity.user.id.clone());
                let mut book = self.name_book.lock().await;
                for entry in reports.items {
                    if direct_reports.len() >= MAX_DIRECT_REPORTS_SEED {
                        break;
                    }
                    let Some(person) = entry.person else { continue };
                    let Some(rec) = map::org_person_record(&person, tenant.tenant_key.as_ref()) else { continue };
                    if !seen_reports.insert(rec.principal.id.as_str().to_string()) {
                        continue;
                    }
                    if let Some(name) = rec.principal.display_name.as_deref() {
                        book.record(rec.principal.id.as_str(), name, NameResolutionSource::Directory);
                    }
                    direct_reports.push(rec);
                }
            }
        }

        Ok(DirectorySelfContext { tenant, self_profile, manager_chain, direct_reports })
    }

    async fn directory_lookup_people(&self, req: DirectoryLookupReq) -> Result<DirectoryLookupRes, ChannelError> {
        let st = self.link.state();
        let (_, wp, _, _) = self.compute_runtime_state(&st).await;
        let caps = self.compute_capabilities(&st, wp).await;
        if !caps.directory.spec().is_some_and(|d| d.supports_people_lookup) {
            return Err(ChannelError::capability_unsupported(
                CapabilityKey::Directory,
                caps.directory.gap_reason().cloned().unwrap_or(CapabilityGapReason::PlatformUnsupported),
            ));
        }
        let max_ids = self.build_limits().clamped_to_ceiling().max_ids_per_call;
        if req.ids.len() > max_ids {
            return Err(ChannelError::limit_exceeded(
                ChannelErrorCode::InvalidRequest,
                "max_ids_per_call",
                max_ids as u64,
                Some(req.ids.len() as u64),
            ));
        }
        for id in &req.ids {
            if !is_valid_opaque_id(id.as_str()) {
                return Err(ChannelError::invalid_field("ids", "invalid_opaque_id"));
            }
        }
        let tenant_key = st.identity.as_ref().map(|id| self.classify_tenant(id, &st)).and_then(|t| t.tenant_key);
        let raw_ids: Vec<&str> = req.ids.iter().map(PrincipalId::as_str).collect();
        let batch: People = self.gw("people.batch", json!({ "users": raw_ids })).await?;
        let mut by_id: HashMap<String, OrgPersonRecord> = HashMap::new();
        {
            let mut book = self.name_book.lock().await;
            for p in &batch.people {
                if let Some(rec) = map::org_person_record(p, tenant_key.as_ref()) {
                    if let Some(name) = rec.principal.display_name.as_deref() {
                        book.record(rec.principal.id.as_str(), name, NameResolutionSource::Directory);
                    }
                    by_id.insert(rec.principal.id.as_str().to_string(), rec);
                }
            }
        }
        let mut people = Vec::new();
        let mut not_found = Vec::new();
        for id in req.ids {
            if let Some(rec) = by_id.remove(id.as_str()) {
                people.push(rec);
            } else {
                not_found.push(id);
            }
        }
        Ok(DirectoryLookupRes { people, not_found })
    }

    async fn directory_list_departments(&self, req: DepartmentListReq) -> Result<DepartmentListPage, ChannelError> {
        let st = self.link.state();
        let (_, wp, _, _) = self.compute_runtime_state(&st).await;
        let caps = self.compute_capabilities(&st, wp).await;
        let Some(spec) = caps.directory.spec().filter(|d| d.supports_department_list).cloned() else {
            return Err(ChannelError::capability_unsupported(
                CapabilityKey::Directory,
                caps.directory.gap_reason().cloned().unwrap_or(CapabilityGapReason::PlatformUnsupported),
            ));
        };
        let cap = spec.max_page_limit.clamp(1, MAX_DIRECTORY_PAGE_LIMIT);
        let limit = req.limit.clamp(1, cap) as usize;

        if let Some(parent_id) = &req.parent_id {
            if !is_valid_opaque_id(parent_id.as_str()) {
                return Err(ChannelError::invalid_field("parent_id", "invalid_opaque_id"));
            }
            let local_offset = parse_dir_offset(req.cursor.as_ref())?;
            let mut params = Map::new();
            params.insert("department".to_string(), json!(parent_id.as_str()));
            params.insert("limit".to_string(), json!(limit));
            if local_offset.is_none()
                && let Some(cur) = req.cursor.as_ref()
            {
                params.insert("cursor".to_string(), json!(cur.as_str()));
            }
            let page: GwOrgDepartment = self.gw("org.department", Value::Object(params)).await?;
            let all: Vec<DepartmentRef> = page.sub_departments.iter().filter_map(map::department_ref).collect();
            let gw_next = page.next.or(page.cursor).filter(|s| !s.trim().is_empty());
            return Ok(slice_department_page(all, local_offset, limit, gw_next, page.has_more));
        }

        let local_offset = parse_dir_offset(req.cursor.as_ref())?;
        let root: GwOrgRoot = self.gw("org.root", json!({})).await?;
        let all: Vec<DepartmentRef> = root.departments.iter().filter_map(map::department_ref).collect();
        let gw_next = root.next.or(root.cursor).filter(|s| !s.trim().is_empty());
        Ok(slice_department_page(all, local_offset, limit, gw_next, root.has_more))
    }

    async fn directory_list_department_members(
        &self,
        req: DepartmentMembersReq,
    ) -> Result<OrgPersonPage, ChannelError> {
        let st = self.link.state();
        let (_, wp, _, _) = self.compute_runtime_state(&st).await;
        let caps = self.compute_capabilities(&st, wp).await;
        let Some(spec) = caps.directory.spec().filter(|d| d.supports_department_members).cloned() else {
            return Err(ChannelError::capability_unsupported(
                CapabilityKey::Directory,
                caps.directory.gap_reason().cloned().unwrap_or(CapabilityGapReason::PlatformUnsupported),
            ));
        };
        if !is_valid_opaque_id(req.department_id.as_str()) {
            return Err(ChannelError::invalid_field("department_id", "invalid_opaque_id"));
        }
        let cap = spec.max_page_limit.clamp(1, MAX_DIRECTORY_PAGE_LIMIT);
        let limit = req.limit.clamp(1, cap) as usize;
        let local_offset = parse_dir_offset(req.cursor.as_ref())?;
        let mut params = Map::new();
        params.insert("department".to_string(), json!(req.department_id.as_str()));
        params.insert("limit".to_string(), json!(limit));
        if local_offset.is_none()
            && let Some(cur) = req.cursor.as_ref()
        {
            params.insert("cursor".to_string(), json!(cur.as_str()));
        }
        let page: GwOrgDepartment = self.gw("org.department", Value::Object(params)).await?;
        let tenant_key = st.identity.as_ref().map(|id| self.classify_tenant(id, &st)).and_then(|t| t.tenant_key);
        let mut all = Vec::new();
        {
            let mut book = self.name_book.lock().await;
            for p in &page.members {
                if let Some(rec) = map::org_person_record(p, tenant_key.as_ref()) {
                    if let Some(name) = rec.principal.display_name.as_deref() {
                        book.record(rec.principal.id.as_str(), name, NameResolutionSource::Directory);
                    }
                    all.push(rec);
                }
            }
        }
        let gw_next = page.next.or(page.cursor).filter(|s| !s.trim().is_empty());
        Ok(slice_people_page(all, local_offset, limit, gw_next, page.has_more))
    }

    async fn directory_search_people(&self, req: DirectorySearchReq) -> Result<OrgPersonPage, ChannelError> {
        let st = self.link.state();
        let (_, wp, _, _) = self.compute_runtime_state(&st).await;
        let caps = self.compute_capabilities(&st, wp).await;
        let Some(spec) = caps.directory.spec().filter(|d| d.supports_search).cloned() else {
            return Err(ChannelError::capability_unsupported(
                CapabilityKey::Directory,
                caps.directory.gap_reason().cloned().unwrap_or(CapabilityGapReason::PlatformUnsupported),
            ));
        };
        if req.query.trim().is_empty() {
            return Err(ChannelError::invalid_field("query", "empty"));
        }
        if req.limit > MAX_DIRECTORY_PAGE_LIMIT {
            return Err(ChannelError::invalid_field("limit", "exceeds_max_directory_page_limit"));
        }
        let cap = spec.max_page_limit.clamp(1, MAX_DIRECTORY_PAGE_LIMIT).min(GATEWAY_PEOPLE_SEARCH_MAX);
        let limit = req.limit.clamp(1, cap) as usize;
        let page: GwPeopleSearchPage =
            self.gw("people.search", json!({ "query": req.query.trim(), "limit": limit })).await?;
        let tenant_key = st.identity.as_ref().map(|id| self.classify_tenant(id, &st)).and_then(|t| t.tenant_key);
        let mut people = Vec::new();
        {
            let mut book = self.name_book.lock().await;
            for hit in page.items {
                if people.len() >= limit {
                    break;
                }
                let Some(person) = hit.user.or(hit.flat) else { continue };
                if let Some(rec) = map::org_person_record(&person, tenant_key.as_ref()) {
                    if let Some(name) = rec.principal.display_name.as_deref() {
                        book.record(rec.principal.id.as_str(), name, NameResolutionSource::Directory);
                    }
                    people.push(rec);
                }
            }
        }
        let next_cursor = page.next.or(page.cursor).filter(|s| !s.trim().is_empty()).map(SyncCursor::from);
        let has_more = page.has_more.unwrap_or(next_cursor.is_some()) && next_cursor.is_some();
        Ok(OrgPersonPage { people, next_cursor: has_more.then_some(next_cursor).flatten(), has_more })
    }
}

fn base_write_policy(st: &LinkState) -> WritePolicy {
    let any_write = (st.has_feature("im.v1") && st.has_scope("messages.send"))
        || (st.has_feature("recall.v1") && st.has_scope("messages.recall"))
        || (st.has_feature("im.v1") && st.has_scope("reactions.write"));
    if !any_write {
        return WritePolicy::Forbidden;
    }
    match st.write_mode() {
        Some("open") => WritePolicy::Allowed,
        Some("forbidden") | Some("none") => WritePolicy::Forbidden,
        _ => WritePolicy::Restricted,
    }
}

fn parse_dir_offset(cursor: Option<&SyncCursor>) -> Result<Option<usize>, ChannelError> {
    let Some(cur) = cursor else { return Ok(None) };
    let Some(raw) = cur.as_str().strip_prefix(DIR_OFFSET_PREFIX) else {
        return Ok(None);
    };
    raw.parse::<usize>().map(Some).map_err(|_| ChannelError::invalid_field("cursor", "invalid_cursor"))
}

fn slice_department_page(
    all: Vec<DepartmentRef>,
    local_offset: Option<usize>,
    limit: usize,
    gw_next: Option<String>,
    gw_has_more: Option<bool>,
) -> DepartmentListPage {
    let start = local_offset.unwrap_or(0);
    if start > 0 || all.len() > limit {
        let end = (start + limit).min(all.len());
        let slice = if start < all.len() { all[start..end].to_vec() } else { Vec::new() };
        let has_more = end < all.len();
        let next_cursor = has_more.then(|| SyncCursor::from(format!("{DIR_OFFSET_PREFIX}{end}")));
        return DepartmentListPage { departments: slice, next_cursor, has_more };
    }
    let next_cursor = gw_next.map(SyncCursor::from);
    let has_more = gw_has_more.unwrap_or(next_cursor.is_some()) && next_cursor.is_some();
    DepartmentListPage { departments: all, next_cursor: has_more.then_some(next_cursor).flatten(), has_more }
}

fn slice_people_page(
    all: Vec<OrgPersonRecord>,
    local_offset: Option<usize>,
    limit: usize,
    gw_next: Option<String>,
    gw_has_more: Option<bool>,
) -> OrgPersonPage {
    let start = local_offset.unwrap_or(0);
    if start > 0 || all.len() > limit {
        let end = (start + limit).min(all.len());
        let slice = if start < all.len() { all[start..end].to_vec() } else { Vec::new() };
        let has_more = end < all.len();
        let next_cursor = has_more.then(|| SyncCursor::from(format!("{DIR_OFFSET_PREFIX}{end}")));
        return OrgPersonPage { people: slice, next_cursor, has_more };
    }
    let next_cursor = gw_next.map(SyncCursor::from);
    let has_more = gw_has_more.unwrap_or(next_cursor.is_some()) && next_cursor.is_some();
    OrgPersonPage { people: all, next_cursor: has_more.then_some(next_cursor).flatten(), has_more }
}

fn build_capabilities(
    st: &LinkState,
    account_mode: AccountMode,
    write_policy: WritePolicy,
    tenant_kind: TenantKind,
    enabled: Option<&HashSet<CapabilityKey>>,
) -> ChannelCapabilities {
    let allowed = |k: CapabilityKey| enabled.is_none_or(|set| set.contains(&k));
    let has = |f: &str, s: &str| st.has_feature(f) && st.has_scope(s);
    let can_send = write_policy != WritePolicy::Forbidden && has("im.v1", "messages.send");
    let can_read_im = has("im.v1", "messages.read");
    let is_bot = account_mode == AccountMode::Bot;
    let bot_cards = is_bot && can_send && st.has_feature("cards.v1");

    let threads = if !allowed(CapabilityKey::Threads) {
        CapabilityState::unavailable(CapabilityGapReason::DisabledByRemotePolicy)
    } else if has("threads.v1", "messages.read") {
        CapabilityState::available(ThreadSpec {
            model: ThreadModel::SubStream,
            can_start_from_message: can_send,
            can_create_standalone_topic: false,
            supports_broadcast_to_space: false,
            supports_thread_history: true,
        })
    } else {
        CapabilityState::unavailable(CapabilityGapReason::PlatformUnsupported)
    };

    let reply_quote = if !allowed(CapabilityKey::ReplyQuote) {
        CapabilityState::unavailable(CapabilityGapReason::DisabledByRemotePolicy)
    } else if can_read_im {
        CapabilityState::available(ReplyQuoteSpec {
            supports_inbound_quote: true,
            supports_outbound_quote: can_send,
            supports_quote_inside_thread: has("threads.v1", "messages.read") && can_send,
            degrades_to_prefix_quote: false,
        })
    } else {
        CapabilityState::unavailable(CapabilityGapReason::MissingPermission { scope_code: "messages.read".to_string() })
    };

    let rich_text = if !allowed(CapabilityKey::RichText) {
        CapabilityState::unavailable(CapabilityGapReason::DisabledByRemotePolicy)
    } else if can_read_im {
        CapabilityState::available(RichTextSpec {
            inbound_styles: TextStyleFlags::NONE.bold().italic().strike().underline().code(),
            outbound_styles: TextStyleFlags::NONE.bold().italic().strike().code(),
            supports_code_blocks: true,
            supports_lists: true,
            supports_headings: true,
            supports_block_quotes: true,
            supports_dividers: true,
            supports_footer_block: false,
            supports_inline_mentions: true,
            supports_custom_emoji: true,
        })
    } else {
        CapabilityState::unavailable(CapabilityGapReason::MissingPermission { scope_code: "messages.read".to_string() })
    };

    let attachments = if !allowed(CapabilityKey::Attachments) {
        CapabilityState::unavailable(CapabilityGapReason::DisabledByRemotePolicy)
    } else if has("media.v1", "messages.read") {
        let writable =
            if can_send && st.has_feature("media.v1") { vec![MediaKind::Image, MediaKind::File] } else { Vec::new() };
        CapabilityState::available(AttachmentSpec {
            readable_kinds: vec![
                MediaKind::Image,
                MediaKind::File,
                MediaKind::Audio,
                MediaKind::Video,
                MediaKind::Sticker,
            ],
            writable_kinds: writable,
            supports_embedded_rich_media: true,
            supports_voice_transcript: false,
            max_upload_bytes: Some(DEFAULT_MAX_ATTACHMENT_BYTES),
            max_download_bytes: Some(DEFAULT_MAX_ATTACHMENT_BYTES),
        })
    } else if !st.has_feature("media.v1") {
        CapabilityState::unavailable(CapabilityGapReason::PlatformUnsupported)
    } else {
        CapabilityState::unavailable(CapabilityGapReason::MissingPermission { scope_code: "messages.read".to_string() })
    };

    let cards = if !allowed(CapabilityKey::Cards) {
        CapabilityState::unavailable(CapabilityGapReason::DisabledByRemotePolicy)
    } else if can_read_im {
        CapabilityState::available(CardSpec {
            can_extract_inbound: true,
            can_send_outbound: bot_cards,
            supports_actions: bot_cards,
            supports_fields: true,
            supports_footer: true,
            max_actions: bot_cards.then_some(8),
        })
    } else {
        CapabilityState::unavailable(CapabilityGapReason::MissingPermission { scope_code: "messages.read".to_string() })
    };

    let editing = if !allowed(CapabilityKey::Editing) {
        CapabilityState::unavailable(CapabilityGapReason::DisabledByRemotePolicy)
    } else if can_send && st.has_feature("edit.v1") {
        CapabilityState::available(EditSpec {
            receives_inbound_edits: can_read_im,
            can_edit_text: true,
            can_edit_card: bot_cards,
            min_interval_ms: EDIT_MIN_INTERVAL_MS,
            max_window_secs: None,
            max_edits_per_message: None,
        })
    } else if can_read_im {
        CapabilityState::degraded(
            EditSpec {
                receives_inbound_edits: true,
                can_edit_text: false,
                can_edit_card: false,
                min_interval_ms: EDIT_MIN_INTERVAL_MS,
                max_window_secs: None,
                max_edits_per_message: None,
            },
            CapabilityGapReason::PlatformUnsupported,
        )
    } else {
        CapabilityState::unavailable(CapabilityGapReason::PlatformUnsupported)
    };

    let can_recall = write_policy != WritePolicy::Forbidden && has("recall.v1", "messages.recall");
    let deletion = if !allowed(CapabilityKey::Deletion) {
        CapabilityState::unavailable(CapabilityGapReason::DisabledByRemotePolicy)
    } else if can_recall {
        CapabilityState::available(DeleteSpec {
            receives_inbound_deletes: can_read_im,
            can_delete_own_messages: true,
            max_window_secs: Some(RECALL_WINDOW_SECS),
        })
    } else if can_read_im {
        CapabilityState::degraded(
            DeleteSpec { receives_inbound_deletes: true, can_delete_own_messages: false, max_window_secs: None },
            if !st.has_feature("recall.v1") {
                CapabilityGapReason::PlatformUnsupported
            } else {
                CapabilityGapReason::MissingPermission { scope_code: "messages.recall".to_string() }
            },
        )
    } else {
        CapabilityState::unavailable(CapabilityGapReason::PlatformUnsupported)
    };

    let can_react = write_policy != WritePolicy::Forbidden && has("im.v1", "reactions.write");
    let recv_react = st.has_feature("reactions_events.v1") && can_read_im;
    let reactions = if !allowed(CapabilityKey::Reactions) {
        CapabilityState::unavailable(CapabilityGapReason::DisabledByRemotePolicy)
    } else if can_react || recv_react {
        CapabilityState::available(ReactionSpec {
            receives_inbound_reactions: recv_react,
            can_add_remove_reactions: can_react,
            supports_custom_emoji: true,
            distinguishes_manual_origin: recv_react,
        })
    } else {
        CapabilityState::unavailable(CapabilityGapReason::MissingPermission {
            scope_code: "reactions.write".to_string(),
        })
    };

    let read_state = CapabilityState::unavailable(CapabilityGapReason::PlatformUnsupported);

    let history = if !allowed(CapabilityKey::History) {
        CapabilityState::unavailable(CapabilityGapReason::DisabledByRemotePolicy)
    } else if can_read_im {
        CapabilityState::available(HistorySpec {
            supports_space_history: st.has_feature("history_time.v1"),
            supports_get_message: true,
            supports_thread_history: st.has_feature("threads.v1"),
            supports_forward_expand: st.has_feature("forward_expand.v1"),
            supports_platform_search: has("search.v1", "search.read"),
            retention_window_secs: None,
        })
    } else {
        CapabilityState::unavailable(CapabilityGapReason::MissingPermission { scope_code: "messages.read".to_string() })
    };

    let audience = if !allowed(CapabilityKey::Audience) {
        CapabilityState::unavailable(CapabilityGapReason::DisabledByRemotePolicy)
    } else if has("im.v1", "chats.read") {
        CapabilityState::available(AudienceSpec {
            can_list_spaces: true,
            can_list_members: st.has_feature("chat_members.v1"),
            reports_member_count: true,
            reports_external_boundary: true,
            receives_membership_events: st.has_feature("membership_events.v1"),
            cross_app_keys: vec![IdentityKeyKind::UnionId, IdentityKeyKind::Email],
        })
    } else {
        CapabilityState::unavailable(CapabilityGapReason::MissingPermission { scope_code: "chats.read".to_string() })
    };

    let interactivity = if !allowed(CapabilityKey::Interactivity) {
        CapabilityState::unavailable(CapabilityGapReason::DisabledByRemotePolicy)
    } else if !is_bot {
        CapabilityState::unavailable(CapabilityGapReason::ModeUnsupported)
    } else if bot_cards && st.has_feature("interactions.v1") {
        CapabilityState::available(InteractivitySpec {
            card_actions: true,
            slash_commands: false,
            ack_deadline_ms: INTERACTION_ACK_DEADLINE_MS,
            supports_in_place_card_update: true,
        })
    } else {
        CapabilityState::unavailable(CapabilityGapReason::PlatformUnsupported)
    };
    let signals = CapabilityState::unavailable(CapabilityGapReason::PlatformUnsupported);
    let native_links = CapabilityState::unavailable(CapabilityGapReason::PlatformUnsupported);

    let live_turn = if !allowed(CapabilityKey::LiveTurn) {
        CapabilityState::unavailable(CapabilityGapReason::DisabledByRemotePolicy)
    } else if !is_bot {
        CapabilityState::unavailable(CapabilityGapReason::ModeUnsupported)
    } else if bot_cards && st.has_feature("edit.v1") {
        let has_interactive = st.has_feature("interactions.v1");
        CapabilityState::available(LiveTurnSpec {
            supports_streaming_updates: true,
            supports_structured_process: true,
            supports_stop_action: has_interactive,
            supports_approval_prompt: has_interactive,
            supports_human_input_form: has_interactive,
            supports_proactive_notify: true,
            stream_update_interval_ms: DEFAULT_STREAM_UPDATE_INTERVAL_MS,
            max_card_answer_chars: Some(MAX_ANSWER_RUNES as u32),
        })
    } else {
        CapabilityState::unavailable(CapabilityGapReason::PlatformUnsupported)
    };

    let directory = if !allowed(CapabilityKey::Directory) {
        CapabilityState::unavailable(CapabilityGapReason::DisabledByRemotePolicy)
    } else if tenant_kind == TenantKind::Personal || !st.has_feature("org.v1") {
        CapabilityState::unavailable(CapabilityGapReason::PlatformUnsupported)
    } else {
        let has_people = st.has_scope("people.read");
        let has_org = st.has_scope("org.read");
        if !has_people && !has_org {
            CapabilityState::unavailable(CapabilityGapReason::MissingPermission { scope_code: "org.read".to_string() })
        } else {
            CapabilityState::available(DirectorySpec {
                supports_self_context: has_people || has_org,
                supports_people_lookup: has_people,
                supports_department_list: has_org,
                supports_department_members: has_org,
                supports_search: has_people,
                provides_reporting_line: has_org,
                max_page_limit: DEFAULT_DIRECTORY_PAGE_LIMIT,
            })
        }
    };

    ChannelCapabilities {
        threads,
        reply_quote,
        rich_text,
        attachments,
        cards,
        editing,
        deletion,
        reactions,
        read_state,
        history,
        audience,
        interactivity,
        signals,
        native_links,
        directory,
        live_turn,
    }
}

fn active_channel_capability_names(caps: &ChannelCapabilities) -> Vec<String> {
    let pairs: [(&str, bool); 16] = [
        ("threads", caps.threads.is_usable()),
        ("reply_quote", caps.reply_quote.is_usable()),
        ("rich_text", caps.rich_text.is_usable()),
        ("attachments", caps.attachments.is_usable()),
        ("cards", caps.cards.is_usable()),
        ("editing", caps.editing.is_usable()),
        ("deletion", caps.deletion.is_usable()),
        ("reactions", caps.reactions.is_usable()),
        ("read_state", caps.read_state.is_usable()),
        ("history", caps.history.is_usable()),
        ("audience", caps.audience.is_usable()),
        ("interactivity", caps.interactivity.is_usable()),
        ("signals", caps.signals.is_usable()),
        ("native_links", caps.native_links.is_usable()),
        ("directory", caps.directory.is_usable()),
        ("live_turn", caps.live_turn.is_usable()),
    ];
    pairs.into_iter().filter(|&(_, on)| on).map(|(k, _)| k.to_string()).collect()
}

fn locator_primary_id(loc: &MessageLocator) -> Option<&str> {
    loc.source_id
        .as_ref()
        .map(MessageSourceId::as_str)
        .or_else(|| loc.platform_id.as_ref().map(PlatformMessageId::as_str))
        .filter(|s| is_valid_opaque_id(s))
}

fn build_send_rpc(target: &OutboundTarget) -> Result<(&'static str, Map<String, Value>), ChannelError> {
    let mut params = Map::new();
    match &target.thread {
        ThreadTarget::MainTimeline => {
            if let Some(reply) = &target.reply_to {
                let Some(mid) = locator_primary_id(reply) else {
                    return Err(ChannelError::invalid_field("target.reply_to", "invalid_message_locator"));
                };
                params.insert("message".to_string(), json!(mid));
                params.insert("in_thread".to_string(), json!(false));
                Ok(("messages.reply", params))
            } else {
                params.insert("chat".to_string(), json!(target.space_id.as_str()));
                Ok(("messages.send", params))
            }
        }
        ThreadTarget::StartFromMessage { locator } => {
            let Some(mid) = locator_primary_id(locator) else {
                return Err(ChannelError::invalid_field("target.thread.locator", "invalid_message_locator"));
            };
            params.insert("in_thread".to_string(), json!(true));
            if let Some(reply) = &target.reply_to {
                let Some(rid) = locator_primary_id(reply) else {
                    return Err(ChannelError::invalid_field("target.reply_to", "invalid_message_locator"));
                };
                if rid == mid {
                    params.insert("message".to_string(), json!(mid));
                } else {
                    params.insert("thread".to_string(), json!(mid));
                    params.insert("reply_to".to_string(), json!(rid));
                }
            } else {
                params.insert("message".to_string(), json!(mid));
            }
            Ok(("messages.reply", params))
        }
        ThreadTarget::Existing { thread_id } => {
            params.insert("thread".to_string(), json!(thread_id.as_str()));
            params.insert("in_thread".to_string(), json!(true));
            if let Some(reply) = &target.reply_to {
                let Some(rid) = locator_primary_id(reply) else {
                    return Err(ChannelError::invalid_field("target.reply_to", "invalid_message_locator"));
                };
                params.insert("reply_to".to_string(), json!(rid));
            }
            Ok(("messages.reply", params))
        }
        ThreadTarget::CreateTopic { .. } => {
            Err(ChannelError::capability_unsupported(CapabilityKey::Threads, CapabilityGapReason::PlatformUnsupported))
        }
    }
}

fn parse_cursor_pos(raw: &str) -> Option<u64> {
    raw.strip_prefix(CURSOR_PREFIX)?.parse::<u64>().ok()
}

fn is_loopback_url(url: &url::Url) -> bool {
    match url.host() {
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        Some(url::Host::Domain(d)) => d.eq_ignore_ascii_case("localhost"),
        None => false,
    }
}

/// Fail-closed magic-byte raster image detection for proxied avatars (blocks SVG/HTML XSS).
fn sniff_raster_avatar_mime(bytes: &[u8]) -> Option<&'static str> {
    if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        Some("image/png")
    } else if bytes.starts_with(&[0xFF, 0xD8, 0xFF]) {
        Some("image/jpeg")
    } else if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        Some("image/gif")
    } else if bytes.len() >= 12 && &bytes[..4] == b"RIFF" && &bytes[8..12] == b"WEBP" {
        Some("image/webp")
    } else {
        None
    }
}
