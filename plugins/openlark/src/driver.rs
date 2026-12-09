//! Unified `channel.v2` [`ChannelDriver`] implementation (`OpenLarkDriver`) bridging Steve Hub
//! to `openlark-gateway` over ONE shared WebSocket connection and ONE plugin process.
//!
//! Serves IM (`channel.v2`), Calendar (`calendar.v1`), and read-only multi-domain workplace ops
//! (`workspace_ops.v1`) on the same connection, with honest dynamic capability negotiation,
//! 48h persistent idempotency, G4 echo attribution, bounded backpressure, and upstream revoke.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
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
    AccountMode, AckBatchReq, ActorOrigin, AssetId, AttachmentSpec, AudienceSpec, AuthState, AuthStateEvent,
    CHANNEL_PROFILE_ID, CHANNEL_PROTOCOL_VERSION, CapabilityGapReason, CapabilityKey, CapabilityState, CardSpec,
    ChannelCapabilities, ChannelDriver, ChannelError, ChannelErrorCode, ChannelHello, ChannelLimits, CloseTurnReq,
    ConfigureCapabilitiesReq, DEFAULT_DIRECTORY_PAGE_LIMIT, DEFAULT_MAX_ATTACHMENT_BYTES, DEFAULT_MAX_UNACKED_BATCHES,
    DEFAULT_SPEC_VERSION, DeleteMessageReq, DeleteReason, DeleteSpec, DepartmentListPage, DepartmentListReq,
    DepartmentMembersReq, DepartmentRef, DirectoryLookupReq, DirectoryLookupRes, DirectorySearchReq,
    DirectorySelfContext, DirectorySpec, DisconnectReq, DisconnectRes, DriverHealth, EditMessageReq, EditReceipt,
    EditSpec, EmojiRef, ErrorScope, EventId, ExpandForwardReq, ForwardedBundle, GapScope, GetMessagesReq, HistoryOrder,
    HistoryPage, HistoryReq, HistorySpec, IdentityKeyKind, InboundBatch, InboundEnvelope, InboundEvent, InteractionAck,
    InteractionId, MAX_DIRECT_REPORTS_SEED, MAX_DIRECTORY_PAGE_LIMIT, MAX_REPORTING_CHAIN_HOPS,
    MEMBER_SCAN_MAX_PAGES_PER_ROUND, MENTION_SCAN_WINDOW_PAGES, MarkReadReq, MediaDownloadReq, MediaKind, MediaPayload,
    MediaUploadReq, MediaUploadRes, MemberListPage, MemberListReq, MessageContent, MessageCreatedEvent,
    MessageDeletedEvent, MessageEditedEvent, MessageLocator, MessageReactionSummary, MessageReceipt, MessageSourceId,
    MissingScopeNotice, NameResolutionSource, OpenDirectSpaceReq, OpenTurnReq, OrgMemberProfile, OrgPersonPage,
    OrgPersonRecord, OutboundTarget, PlatformCode, PlatformMessageId, PluginId, PrincipalId, PrincipalKind,
    PrincipalRef, ProactiveNotifyReq, ProfileCallReq, ProfileCallRes, ProfileDecl, ProfileLookupReq, ProfileLookupRes,
    PromptApprovalReq, PromptHumanInputReq, RawJson, ReactionChangedEvent, ReactionId, ReactionOp, ReactionReceipt,
    ReactionReq, ReactionSpec, RemoteSpaceId, ReplyQuoteSpec, RetryDirective, RevokeStatus, RichTextSpec, SearchReq,
    SendMessageReq, SettleApprovalReq, SettleHumanInputReq, SpaceChangeKind, SpaceKind, SpaceListPage, SpaceListReq,
    SpaceMetadata, SpaceUpdatedEvent, StreamGapEvent, StreamGapReason, SubscribeFrom, SubscribeReq, SubscribeRes,
    SubscriptionId, SyncCursor, TenantInfo, TenantKind, TextStyleFlags, ThreadHistoryReq, ThreadId, ThreadModel,
    ThreadSpec, ThreadTarget, TimestampMs, TurnEventReq, TurnHandle, TurnReceipt, TypingReq, UpstreamState,
    WritePolicy, is_valid_idempotency_key, is_valid_opaque_id,
};
use tokio::sync::{Mutex, Notify, Semaphore, mpsc, watch};

use crate::chat_map::{ChatMapStore, InternalLookup};
use crate::config::Settings;
use crate::connector;
use crate::dedup::{AccountPacer, InboundDedupStore, gateway_idempotency_key};
use crate::emoji;
use crate::gateway::client::GwError;
use crate::gateway::link::{Identity, Link, LinkState, LinkStatus, Session};
use crate::gateway::wire::{
    Change, Chat, ChatListPage, ChatMembersPage, ChatRef, GwOrgDepartment, GwOrgReportLine, GwOrgReports, GwOrgRoot,
    GwPeopleSearchPage, GwPersonCard, GwReactionChange, GwReactionCount, GwReactionsPage, HistoryPage as GwHistoryPage,
    Mention as GwMention, Message as GwMessage, People, Subscribed, User as GwUser,
};
use crate::idem::{IdemCheck, IdemStore, StoredReceipt};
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

/// Default lookback window (60 s in ms) synthesized when a gateway `gap` change carries only `at_ms`.
const DEFAULT_GAP_LOOKBACK_MS: i64 = 60_000;

/// `openlark-protocol::im::CHATS_LIST_MAX`.
const GATEWAY_CHATS_LIST_MAX: u32 = 100;

/// `openlark-protocol::im::MEMBERS_MAX`.
const GATEWAY_MEMBERS_MAX: u32 = 200;

/// `openlark-protocol::im::HISTORY_MAX`.
const GATEWAY_HISTORY_MAX: u32 = 100;

/// `openlark-protocol::im::REACTIONS_LIST_MAX`.
const GATEWAY_REACTIONS_LIST_MAX: usize = 100;

/// Maximum per-message reaction snapshots cached in RAM so cold/warm fallback `reactions.list` diffs stay bounded.
const REACTION_SNAPSHOT_CACHE_MAX_ENTRIES: usize = 2_048;

/// Window during which plugin-initiated `reactions.add`/`reactions.remove` echoes are recognized as `SelfViaPlugin`.
const PLUGIN_REACTION_ECHO_TTL: Duration = Duration::from_secs(60);

/// Maximum tracked recent plugin reaction operations kept for fallback echo attribution.
const RECENT_PLUGIN_REACTIONS_MAX: usize = 512;

/// Maximum queued gateway change entries coalesced per feeder turn.
const GATEWAY_CHANGES_COALESCE_MAX: usize = 512;

/// Maximum unique decimal message IDs queried in one fallback `reactions.list` batch.
const FALLBACK_REACTION_BATCH_CAP: usize = GATEWAY_REACTIONS_LIST_MAX;

/// Maximum chatless reaction `messages.get` RPCs allowed within `settings.timing.fallback_reaction_window`.
const FALLBACK_REACTION_CHAT_RESOLVE_CAP: usize = 8;

/// Maximum fallback `reactions.list` RPCs allowed within `settings.timing.fallback_reaction_window`
/// (>= 3 to support rapid back-to-back toggle updates while capping reaction storms).
const FALLBACK_REACTION_MAX_RPCS_PER_WINDOW: usize = 6;

/// Hard cap on distinct `msg_id` entries retained in the background reaction worker queue.
const FALLBACK_REACTION_BACKLOG_MAX: usize = 1_024;

/// Maximum queued structured deltas buffered per message before folding decimal messages into fallback refresh.
const FALLBACK_REACTION_STRUCTURED_PER_MSG_MAX: usize = 64;

/// Maximum retry attempts per message for `messages.get` and `reactions.list` before dropping with `StreamGap`.
const FALLBACK_REACTION_MAX_ATTEMPTS: u32 = 5;

/// Bounded RAM cache mapping `msg_id -> internal_chat_id` for chatless reactions.
const REACTION_CHAT_CACHE_MAX_ENTRIES: usize = 2_048;

/// Channel capacity for explicit background reaction worker flush barrier requests.
const FALLBACK_REACTION_FLUSH_CHANNEL_CAP: usize = 32;

/// Minimum interval between worker `StreamGap` emissions so bursty exhaustion/eviction coalesces cleanly.
const REACTION_GAP_EMIT_MIN_INTERVAL: Duration = Duration::from_secs(5);

/// Cap on distinct chat IDs buffered in `pending_gap_chats` before folding to `GapScope::All`.
const REACTION_PENDING_GAP_CHATS_MAX: usize = 256;

/// `openlark-protocol::org::limits::PEOPLE_SEARCH_MAX`.
const GATEWAY_PEOPLE_SEARCH_MAX: u32 = 50;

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
}

struct SubAckState {
    unacked: VecDeque<u64>,
    acked_seq: u64,
    notify: Arc<Notify>,
}

/// Monotonic sequence tagging every `space_cache` insertion so staged bare `"chat"` `upsert`
/// refreshes never flush prematurely against a stale entry on an already-warm chat.
static SPACE_CACHE_VERSION_SEQ: AtomicU64 = AtomicU64::new(1);

#[derive(Clone)]
struct SpaceCacheEntry {
    meta: SpaceMetadata,
    expires_at: Instant,
    version: u64,
}

#[derive(Clone, Debug)]
struct CachedReactionUser {
    user: Option<GwUser>,
    at_ms: Option<i64>,
    is_mine: bool,
}

/// Active reactor map per message: `lark_emoji -> (user_id -> CachedReactionUser)`.
type MessageReactionSnapshot = BTreeMap<String, BTreeMap<String, CachedReactionUser>>;

#[derive(Default)]
struct ReactionSnapshotCache {
    entries: HashMap<String, MessageReactionSnapshot>,
    order: VecDeque<String>,
}

impl ReactionSnapshotCache {
    fn get(&self, msg_id: &str) -> Option<&MessageReactionSnapshot> {
        self.entries.get(msg_id)
    }

    fn seed_if_absent(&mut self, msg_id: &str) {
        if !self.entries.contains_key(msg_id) {
            self.put(msg_id.to_string(), BTreeMap::new());
        }
    }

    fn put(&mut self, msg_id: String, snap: MessageReactionSnapshot) {
        if !self.entries.contains_key(&msg_id) {
            while self.entries.len() >= REACTION_SNAPSHOT_CACHE_MAX_ENTRIES {
                let Some(oldest) = self.order.pop_front() else { break };
                self.entries.remove(&oldest);
            }
            self.order.push_back(msg_id.clone());
        }
        self.entries.insert(msg_id, snap);
    }

    fn apply_delta(
        &mut self,
        msg_id: &str,
        emoji: &str,
        op: ReactionOp,
        user: &GwUser,
        at_ms: Option<i64>,
        is_mine: bool,
    ) {
        let uid = user.id.trim();
        if uid.is_empty() {
            return;
        }
        let mut snap = self.entries.get(msg_id).cloned().unwrap_or_default();
        match op {
            ReactionOp::Add => {
                snap.entry(emoji.to_string())
                    .or_default()
                    .insert(uid.to_string(), CachedReactionUser { user: Some(user.clone()), at_ms, is_mine });
            }
            ReactionOp::Remove => {
                if let Some(users) = snap.get_mut(emoji) {
                    users.remove(uid);
                    if users.is_empty() {
                        snap.remove(emoji);
                    }
                }
            }
        }
        self.put(msg_id.to_string(), snap);
    }
}

#[derive(Clone, Debug)]
struct RecentPluginReaction {
    msg_id: String,
    lark_emoji: String,
    is_add: bool,
    recorded_at: Instant,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReactionWorkerMetricsSnapshot {
    pub enqueued_fallback: u64,
    pub enqueued_structured_deferred: u64,
    pub coalesced_duplicates: u64,
    pub batch_cap_deferred: u64,
    pub cooldown_deferred: u64,
    pub window_cap_deferred: u64,
    pub chat_resolve_cap_deferred: u64,
    pub chat_resolve_retries: u64,
    pub list_rpc_retries: u64,
    pub list_rpc_timeouts: u64,
    pub chat_resolve_timeouts: u64,
    pub hydrate_sub_timeouts: u64,
    pub dropped_retry_exhausted: u64,
    pub dropped_backlog_overflow: u64,
    pub dropped_structured_overflow: u64,
    pub stream_gaps_emitted: u64,
}

#[derive(Clone)]
struct DeferredStructuredReaction {
    rx: GwReactionChange,
    ch_mine: bool,
    occurred_at: TimestampMs,
}

enum DeferredBatchReaction {
    Structured { msg_id: String, chat: Option<String>, delta: Box<DeferredStructuredReaction> },
    Fallback { msg_id: String, chat: Option<String>, occurred_at: TimestampMs },
}

struct PendingReactionWork {
    chat: Option<String>,
    structured: VecDeque<DeferredStructuredReaction>,
    needs_fallback: bool,
    folded_from_structured: bool,
    fallback_occurred_at: Option<TimestampMs>,
    chat_attempts: u32,
    list_attempts: u32,
    next_retry_at: Option<Instant>,
}

enum WorkerPick {
    StructuredBatch(Vec<(String, String, VecDeque<DeferredStructuredReaction>)>),
    ResolveChat(String),
    FetchFallbackBatch(Vec<(String, String, TimestampMs)>),
    Idle { next_wake: Option<Instant>, in_flight_empty: bool, pending_gap: Option<(bool, Vec<String>, TimestampMs)> },
}

fn max_opt_instant(a: Option<Instant>, b: Option<Instant>) -> Option<Instant> {
    match (a, b) {
        (Some(x), Some(y)) => Some(x.max(y)),
        (Some(x), None) | (None, Some(x)) => Some(x),
        (None, None) => None,
    }
}

fn min_opt_instant(a: Option<Instant>, b: Option<Instant>) -> Option<Instant> {
    match (a, b) {
        (Some(x), Some(y)) => Some(x.min(y)),
        (Some(x), None) | (None, Some(x)) => Some(x),
        (None, None) => None,
    }
}

fn prune_rpc_window(rpcs: &mut VecDeque<Instant>, now: Instant, window: Duration) {
    while let Some(front) = rpcs.front() {
        if now.duration_since(*front) >= window {
            rpcs.pop_front();
        } else {
            break;
        }
    }
}

#[derive(Default)]
struct ReactionWorkerState {
    entries: HashMap<String, PendingReactionWork>,
    order: VecDeque<String>,
    in_flight_msgs: HashSet<String>,
    msg_chat_cache: HashMap<String, String>,
    msg_chat_order: VecDeque<String>,
    list_rpcs: VecDeque<Instant>,
    list_cooldown_until: Option<Instant>,
    chat_rpcs: VecDeque<Instant>,
    chat_cooldown_until: Option<Instant>,
    pending_gap_chats: HashSet<String>,
    pending_gap_all: bool,
    pending_gap_at: Option<TimestampMs>,
    last_gap_at: Option<Instant>,
    cooldown_gate_noted: bool,
    chat_cooldown_gate_noted: bool,
    window_gate_noted: bool,
    chat_window_gate_noted: bool,
    metrics: ReactionWorkerMetricsSnapshot,
}

impl ReactionWorkerState {
    fn is_tracked(&self, msg_id: &str) -> bool {
        self.entries.contains_key(msg_id) || self.in_flight_msgs.contains(msg_id)
    }

    fn lookup_chat(&self, msg_id: &str) -> Option<String> {
        self.msg_chat_cache.get(msg_id).cloned().or_else(|| self.entries.get(msg_id).and_then(|e| e.chat.clone()))
    }

    fn record_msg_chat(&mut self, msg_id: &str, chat_id: &str) -> bool {
        if !is_valid_opaque_id(msg_id) || !is_valid_opaque_id(chat_id) {
            return false;
        }
        if !self.msg_chat_cache.contains_key(msg_id) {
            while self.msg_chat_cache.len() >= REACTION_CHAT_CACHE_MAX_ENTRIES {
                let Some(oldest) = self.msg_chat_order.pop_front() else { break };
                self.msg_chat_cache.remove(&oldest);
            }
            self.msg_chat_order.push_back(msg_id.to_string());
        }
        self.msg_chat_cache.insert(msg_id.to_string(), chat_id.to_string());
        if let Some(entry) = self.entries.get_mut(msg_id) {
            let was_missing = entry.chat.is_none();
            entry.chat = Some(chat_id.to_string());
            if was_missing {
                entry.chat_attempts = 0;
                if !entry.needs_fallback || entry.list_attempts == 0 {
                    entry.next_retry_at = None;
                }
                return true;
            }
        }
        false
    }

    fn arm_gap(&mut self, chat: Option<String>, now_ts: TimestampMs) {
        match chat {
            Some(cid) if is_valid_opaque_id(&cid) => {
                if !self.pending_gap_all
                    && !self.pending_gap_chats.contains(&cid)
                    && self.pending_gap_chats.len() >= REACTION_PENDING_GAP_CHATS_MAX
                {
                    self.pending_gap_all = true;
                    self.pending_gap_chats.clear();
                } else if !self.pending_gap_all {
                    self.pending_gap_chats.insert(cid);
                }
            }
            _ => {
                self.pending_gap_all = true;
                self.pending_gap_chats.clear();
            }
        }
        self.pending_gap_at = Some(self.pending_gap_at.map_or(now_ts, |t| t.max(now_ts)));
    }

    fn enqueue(&mut self, op: DeferredBatchReaction) {
        let (msg_id, chat_hint, occurred_at, structured_delta, is_fallback) = match op {
            DeferredBatchReaction::Structured { msg_id, chat, delta } => {
                let ts = delta.occurred_at;
                (msg_id, chat, ts, Some(*delta), false)
            }
            DeferredBatchReaction::Fallback { msg_id, chat, occurred_at } => (msg_id, chat, occurred_at, None, true),
        };
        let resolved_chat = chat_hint.or_else(|| self.msg_chat_cache.get(&msg_id).cloned());

        if let Some(entry) = self.entries.get_mut(&msg_id) {
            self.metrics.coalesced_duplicates += 1;
            if entry.chat.is_none()
                && let Some(cid) = resolved_chat
            {
                entry.chat = Some(cid);
                entry.chat_attempts = 0;
                if !entry.needs_fallback || entry.list_attempts == 0 {
                    entry.next_retry_at = None;
                }
            }
            if is_fallback {
                entry.needs_fallback = true;
                entry.list_attempts = 0;
                entry.fallback_occurred_at =
                    Some(entry.fallback_occurred_at.map_or(occurred_at, |prev| prev.max(occurred_at)));
                if entry.chat.is_some() {
                    entry.next_retry_at = None;
                }
            }
            if let Some(delta) = structured_delta {
                if entry.structured.len() >= FALLBACK_REACTION_STRUCTURED_PER_MSG_MAX {
                    if is_decimal_id(&msg_id) {
                        entry.needs_fallback = true;
                        entry.folded_from_structured = true;
                        entry.list_attempts = 0;
                        entry.fallback_occurred_at = Some(
                            entry.fallback_occurred_at.map_or(delta.occurred_at, |prev| prev.max(delta.occurred_at)),
                        );
                    } else {
                        entry.structured.pop_front();
                        entry.structured.push_back(delta);
                        let gap_chat = entry.chat.clone();
                        self.metrics.dropped_structured_overflow += 1;
                        tracing::warn!(
                            message_id = %msg_id,
                            cap = FALLBACK_REACTION_STRUCTURED_PER_MSG_MAX,
                            "evicting oldest queued structured reaction after per-message cap overflow"
                        );
                        self.arm_gap(gap_chat, occurred_at);
                    }
                } else {
                    entry.structured.push_back(delta);
                }
            }
            return;
        }

        while self.entries.len() >= FALLBACK_REACTION_BACKLOG_MAX {
            let Some(evict_pos) = self.order.iter().position(|id| !self.in_flight_msgs.contains(id)) else {
                break;
            };
            let Some(evicted_id) = self.order.remove(evict_pos) else { break };
            let evicted_chat = self.entries.remove(&evicted_id).and_then(|e| e.chat);
            self.metrics.dropped_backlog_overflow += 1;
            tracing::warn!(
                message_id = %evicted_id,
                cap = FALLBACK_REACTION_BACKLOG_MAX,
                "evicting oldest queued reaction after backlog overflow"
            );
            self.arm_gap(evicted_chat, occurred_at);
        }

        let mut structured = VecDeque::new();
        if let Some(delta) = structured_delta {
            self.metrics.enqueued_structured_deferred += 1;
            structured.push_back(delta);
        }
        if is_fallback {
            self.metrics.enqueued_fallback += 1;
        }
        self.order.push_back(msg_id.clone());
        self.entries.insert(
            msg_id,
            PendingReactionWork {
                chat: resolved_chat,
                structured,
                needs_fallback: is_fallback,
                folded_from_structured: false,
                fallback_occurred_at: is_fallback.then_some(occurred_at),
                chat_attempts: 0,
                list_attempts: 0,
                next_retry_at: None,
            },
        );
    }

    fn cleanup_empty_entry(&mut self, msg_id: &str) {
        let should_remove = self
            .entries
            .get(msg_id)
            .is_some_and(|e| e.structured.is_empty() && !e.needs_fallback && !self.in_flight_msgs.contains(msg_id));
        if should_remove {
            self.entries.remove(msg_id);
            self.order.retain(|id| id != msg_id);
        }
    }

    fn pick_next_step(&mut self, now: Instant, window: Duration, can_fallback: bool) -> WorkerPick {
        if !can_fallback {
            let mut drop_ids = Vec::new();
            let mut dropped_folded = Vec::new();
            for (id, entry) in &mut self.entries {
                if self.in_flight_msgs.contains(id) {
                    continue;
                }
                if entry.needs_fallback && entry.folded_from_structured {
                    dropped_folded.push((
                        id.clone(),
                        entry.chat.clone(),
                        entry.fallback_occurred_at.unwrap_or_else(TimestampMs::now_utc),
                    ));
                }
                entry.needs_fallback = false;
                entry.folded_from_structured = false;
                if entry.structured.is_empty() {
                    drop_ids.push(id.clone());
                }
            }
            for id in drop_ids {
                self.entries.remove(&id);
                self.order.retain(|k| k != &id);
            }
            for (id, chat, ts) in dropped_folded {
                self.metrics.dropped_structured_overflow += 1;
                tracing::warn!(
                    message_id = %id,
                    cap = FALLBACK_REACTION_STRUCTURED_PER_MSG_MAX,
                    "dropping folded structured reaction overflow because fallback reactions.list is unavailable"
                );
                self.arm_gap(chat, ts);
            }
        }

        // Priority 1: known-chat structured reaction deltas run without gateway RPCs.
        let mut structured_batch = Vec::new();
        for id in &self.order {
            if self.in_flight_msgs.contains(id) {
                continue;
            }
            let Some(entry) = self.entries.get_mut(id) else { continue };
            if let Some(chat) = entry.chat.clone()
                && !entry.structured.is_empty()
            {
                let deltas = std::mem::take(&mut entry.structured);
                structured_batch.push((id.clone(), chat, deltas));
                if structured_batch.len() >= FALLBACK_REACTION_BATCH_CAP {
                    break;
                }
            }
        }
        if !structured_batch.is_empty() {
            for (id, _, _) in &structured_batch {
                self.in_flight_msgs.insert(id.clone());
            }
            return WorkerPick::StructuredBatch(structured_batch);
        }

        // Priority 2: chatless reaction resolution via `messages.get` (bounded by cooldown & window cap).
        prune_rpc_window(&mut self.chat_rpcs, now, window);
        let chat_cooldown_wait = self.chat_cooldown_until.filter(|u| *u > now);
        let chat_window_wait = if self.chat_rpcs.len() >= FALLBACK_REACTION_CHAT_RESOLVE_CAP {
            self.chat_rpcs.front().map(|t| *t + window)
        } else {
            None
        };
        if chat_cooldown_wait.is_none() {
            self.chat_cooldown_gate_noted = false;
        }
        if chat_window_wait.is_none() {
            self.chat_window_gate_noted = false;
        }
        if chat_cooldown_wait.is_none() && chat_window_wait.is_none() {
            if let Some(msg_id) = self
                .order
                .iter()
                .find(|id| {
                    !self.in_flight_msgs.contains(*id)
                        && self
                            .entries
                            .get(*id)
                            .is_some_and(|e| e.chat.is_none() && e.next_retry_at.is_none_or(|t| now >= t))
                })
                .cloned()
            {
                self.in_flight_msgs.insert(msg_id.clone());
                self.chat_rpcs.push_back(now);
                return WorkerPick::ResolveChat(msg_id);
            }
        } else {
            if chat_cooldown_wait.is_some() && !self.chat_cooldown_gate_noted {
                let has_any_chatless = self.order.iter().any(|id| {
                    !self.in_flight_msgs.contains(id) && self.entries.get(id).is_some_and(|e| e.chat.is_none())
                });
                if has_any_chatless {
                    self.chat_cooldown_gate_noted = true;
                    self.metrics.cooldown_deferred += 1;
                }
            }
            if chat_window_wait.is_some() && !self.chat_window_gate_noted {
                let has_ready_chatless = self.order.iter().any(|id| {
                    !self.in_flight_msgs.contains(id)
                        && self
                            .entries
                            .get(id)
                            .is_some_and(|e| e.chat.is_none() && e.next_retry_at.is_none_or(|t| now >= t))
                });
                if has_ready_chatless {
                    self.chat_window_gate_noted = true;
                    self.metrics.chat_resolve_cap_deferred += 1;
                }
            }
        }

        // Priority 3: known-chat fallback `reactions.list` batches (up to 100 unique IDs per RPC).
        prune_rpc_window(&mut self.list_rpcs, now, window);
        let list_cooldown_wait = self.list_cooldown_until.filter(|u| *u > now);
        let list_window_wait = if self.list_rpcs.len() >= FALLBACK_REACTION_MAX_RPCS_PER_WINDOW {
            self.list_rpcs.front().map(|t| *t + window)
        } else {
            None
        };
        if list_cooldown_wait.is_none() {
            self.cooldown_gate_noted = false;
        }
        if list_window_wait.is_none() {
            self.window_gate_noted = false;
        }
        if can_fallback {
            let has_any_fallback = self.order.iter().any(|id| {
                !self.in_flight_msgs.contains(id)
                    && self
                        .entries
                        .get(id)
                        .is_some_and(|e| e.chat.is_some() && e.structured.is_empty() && e.needs_fallback)
            });
            let has_ready_fallback = self.order.iter().any(|id| {
                !self.in_flight_msgs.contains(id)
                    && self.entries.get(id).is_some_and(|e| {
                        e.chat.is_some()
                            && e.structured.is_empty()
                            && e.needs_fallback
                            && e.next_retry_at.is_none_or(|t| now >= t)
                    })
            });
            if list_cooldown_wait.is_none() && list_window_wait.is_none() {
                let mut chosen = Vec::new();
                let mut more_ready = false;
                for id in &self.order {
                    if self.in_flight_msgs.contains(id) {
                        continue;
                    }
                    let Some(entry) = self.entries.get(id) else { continue };
                    if let Some(chat) = entry.chat.as_ref()
                        && entry.structured.is_empty()
                        && entry.needs_fallback
                        && entry.next_retry_at.is_none_or(|t| now >= t)
                    {
                        if chosen.len() < FALLBACK_REACTION_BATCH_CAP {
                            chosen.push((
                                id.clone(),
                                chat.clone(),
                                entry.fallback_occurred_at.unwrap_or_else(TimestampMs::now_utc),
                            ));
                        } else {
                            more_ready = true;
                            break;
                        }
                    }
                }
                if !chosen.is_empty() {
                    if more_ready {
                        self.metrics.batch_cap_deferred += 1;
                    }
                    for (id, _, _) in &chosen {
                        self.in_flight_msgs.insert(id.clone());
                        if let Some(entry) = self.entries.get_mut(id) {
                            entry.needs_fallback = false;
                        }
                    }
                    self.list_rpcs.push_back(now);
                    return WorkerPick::FetchFallbackBatch(chosen);
                }
            } else {
                if list_cooldown_wait.is_some() && has_any_fallback && !self.cooldown_gate_noted {
                    self.cooldown_gate_noted = true;
                    self.metrics.cooldown_deferred += 1;
                }
                if list_window_wait.is_some() && has_ready_fallback && !self.window_gate_noted {
                    self.window_gate_noted = true;
                    self.metrics.window_cap_deferred += 1;
                }
            }
        }

        let mut next_wake = None;
        for id in &self.order {
            if self.in_flight_msgs.contains(id) {
                continue;
            }
            let Some(entry) = self.entries.get(id) else { continue };
            if entry.chat.is_none() {
                let gate = max_opt_instant(entry.next_retry_at, max_opt_instant(chat_cooldown_wait, chat_window_wait));
                next_wake = min_opt_instant(next_wake, gate);
            } else if can_fallback && entry.structured.is_empty() && entry.needs_fallback {
                let gate = max_opt_instant(entry.next_retry_at, max_opt_instant(list_cooldown_wait, list_window_wait));
                next_wake = min_opt_instant(next_wake, gate);
            }
        }

        let pending_gap = if self.pending_gap_all || !self.pending_gap_chats.is_empty() {
            if self.last_gap_at.is_none_or(|last| now.duration_since(last) >= REACTION_GAP_EMIT_MIN_INTERVAL) {
                let gap_all = self.pending_gap_all;
                self.pending_gap_all = false;
                let chats: Vec<String> = self.pending_gap_chats.drain().collect();
                let ts = self.pending_gap_at.take().unwrap_or_else(TimestampMs::now_utc);
                self.last_gap_at = Some(now);
                self.metrics.stream_gaps_emitted += 1;
                Some((gap_all, chats, ts))
            } else {
                if let Some(last) = self.last_gap_at {
                    next_wake = min_opt_instant(next_wake, Some(last + REACTION_GAP_EMIT_MIN_INTERVAL));
                }
                None
            }
        } else {
            None
        };

        WorkerPick::Idle { next_wake, in_flight_empty: self.in_flight_msgs.is_empty(), pending_gap }
    }
}

fn is_decimal_id(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit())
}

type InflightMap<T> = std::sync::Mutex<HashMap<String, watch::Receiver<Option<Result<T, ChannelError>>>>>;

struct InflightGuard<'a, T> {
    map: &'a InflightMap<T>,
    key: String,
}

impl<T> Drop for InflightGuard<'_, T> {
    fn drop(&mut self) {
        let mut map = self.map.lock().unwrap_or_else(|e| e.into_inner());
        map.remove(&self.key);
    }
}

enum FlightSlot<'a, T> {
    Leader { tx: watch::Sender<Option<Result<T, ChannelError>>>, guard: InflightGuard<'a, T> },
    Waiter(watch::Receiver<Option<Result<T, ChannelError>>>),
}

struct OwnedInflightGuard<T> {
    map: Arc<InflightMap<T>>,
    key: String,
    notify: Option<Arc<Notify>>,
    slot_released: bool,
}

impl<T> OwnedInflightGuard<T> {
    /// Removes the single-flight entry once the RPC response is committed to memory so
    /// subsequent refresh triggers issue a fresh RPC instead of coalescing onto a completed
    /// response while it waits on disk persistence. `Drop` still fires `notify`.
    fn release_slot(&mut self) {
        if !self.slot_released {
            self.slot_released = true;
            let mut map = self.map.lock().unwrap_or_else(|e| e.into_inner());
            map.remove(&self.key);
        }
    }
}

impl<T> Drop for OwnedInflightGuard<T> {
    fn drop(&mut self) {
        self.release_slot();
        if let Some(notify) = &self.notify {
            notify.notify_one();
        }
    }
}

enum FlightSlotArc<T> {
    Leader { tx: watch::Sender<Option<Result<T, ChannelError>>>, guard: OwnedInflightGuard<T> },
    Waiter(watch::Receiver<Option<Result<T, ChannelError>>>),
    Full,
}

fn acquire_flight_slot<'a, T: Clone>(map: &'a InflightMap<T>, key: &str) -> FlightSlot<'a, T> {
    let mut guard = map.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(rx) = guard.get(key) {
        return FlightSlot::Waiter(rx.clone());
    }
    let (tx, rx) = watch::channel(None);
    guard.insert(key.to_string(), rx);
    FlightSlot::Leader { tx, guard: InflightGuard { map, key: key.to_string() } }
}

fn acquire_flight_slot_arc<T: Clone>(
    map: &Arc<InflightMap<T>>,
    key: &str,
    max_entries: Option<usize>,
    notify: Option<Arc<Notify>>,
) -> FlightSlotArc<T> {
    let mut guard = map.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(rx) = guard.get(key) {
        return FlightSlotArc::Waiter(rx.clone());
    }
    if max_entries.is_some_and(|cap| guard.len() >= cap) {
        return FlightSlotArc::Full;
    }
    let (tx, rx) = watch::channel(None);
    guard.insert(key.to_string(), rx);
    FlightSlotArc::Leader {
        tx,
        guard: OwnedInflightGuard { map: Arc::clone(map), key: key.to_string(), notify, slot_released: false },
    }
}

/// Lookback window (7 days in ms) used by Tier 4b `@mention` sender-name scan.
const MENTION_SCAN_LOOKBACK_MS: i64 = 7 * 24 * 60 * 60 * 1000;

/// Lookahead tolerance (60 s in ms) used by Tier 4b `@mention` sender-name scan.
const MENTION_SCAN_LOOKAHEAD_MS: i64 = 60 * 1000;

/// Page size used by Tier 4a/4b lazy sender-name fallback scans.
const NAME_SCAN_PAGE_LIMIT: u32 = 50;

/// Wall-clock cap for a single off-thread background sender-name resolution task.
const BG_NAME_LOOKUP_TIMEOUT: Duration = Duration::from_secs(30);

/// Maximum concurrent background `chats.get` fetches (aligned with `BG_NAME_CONCURRENCY_MAX`).
const BG_CHAT_FETCH_CONCURRENCY_MAX: usize = 4;

/// Outer timeout cap for a background `chats.get` RPC (covers send backpressure as well as response wait).
const BG_CHAT_FETCH_TIMEOUT: Duration = Duration::from_secs(30);

/// Maximum distinct unresolved chats simultaneously staging realtime inbound events.
const PENDING_CHAT_MAX_CHATS: usize = 64;

/// Maximum FIFO staged events retained per unresolved chat before dropping the oldest event.
const PENDING_CHAT_MAX_EVENTS_PER_CHAT: usize = 128;

/// Global cap on staged inbound events across all unresolved chats (matches `MAX_RETAINED_STREAM_EVENTS`).
const PENDING_CHAT_MAX_TOTAL_EVENTS: usize = 1_024;

/// Maximum hold time for a staged event awaiting space ID resolution before emitting a gap and expiring.
const PENDING_CHAT_MAX_HOLD: Duration = Duration::from_secs(5 * 60);

/// Maintenance tick interval while staged unresolved chats exist in `run_feeder`.
const PENDING_CHAT_RETRY_TICK: Duration = Duration::from_secs(5);

/// Staged-age threshold above which an unresolved chat is reported in periodic stuck-chat summaries.
const PENDING_CHAT_STUCK_WARN_AGE: Duration = Duration::from_secs(30);

/// Minimum interval between periodic stuck-chat summary warning logs.
const PENDING_CHAT_STUCK_WARN_INTERVAL: Duration = Duration::from_secs(60);

/// Minimum interval between refreshed `StreamGap` emissions for a chat that keeps overflowing or expiring.
const PENDING_CHAT_GAP_REFRESH_INTERVAL: Duration = Duration::from_secs(60);

/// Lag threshold (ms from `occurred_at` to feeder emission) above which a warning is logged with per-stage breakdown.
const FEEDER_LAG_WARN_THRESHOLD_MS: i64 = 30_000;

/// Reason a non-edit `message` `update` change's `at_ms` was replaced with `feeder_entered_ms`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum NonEditUpdateTimestampClamp {
    /// `ch.at_ms` was omitted (`None`).
    Missing,
    /// `ch.at_ms` was zero or negative (`<= 0`).
    Invalid,
    /// `ch.at_ms` matched `msg.created_ms` (unpatched gateway echo).
    CreatedMsEcho,
    /// `ch.at_ms` was ahead of `feeder_entered_ms` (future clock skew).
    FutureSkew,
}

impl NonEditUpdateTimestampClamp {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Missing => "missing",
            Self::Invalid => "invalid",
            Self::CreatedMsEcho => "echo",
            Self::FutureSkew => "future_skew",
        }
    }
}

/// Point-in-time counters for non-edit `message` `update` timestamp resolution in the realtime feeder.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct NonEditUpdateTimestampMetricsSnapshot {
    pub accepted_at_ms: u64,
    pub fallback_missing: u64,
    pub clamped_invalid: u64,
    pub clamped_echo: u64,
    pub clamped_future_skew: u64,
}

#[derive(Default)]
struct NonEditUpdateTimestampMetrics {
    accepted_at_ms: AtomicU64,
    fallback_missing: AtomicU64,
    clamped_invalid: AtomicU64,
    clamped_echo: AtomicU64,
    clamped_future_skew: AtomicU64,
}

impl NonEditUpdateTimestampMetrics {
    fn record_accepted(&self) -> u64 {
        self.accepted_at_ms.fetch_add(1, Ordering::Relaxed) + 1
    }

    fn record_clamp(&self, reason: NonEditUpdateTimestampClamp) -> u64 {
        let ctr = match reason {
            NonEditUpdateTimestampClamp::Missing => &self.fallback_missing,
            NonEditUpdateTimestampClamp::Invalid => &self.clamped_invalid,
            NonEditUpdateTimestampClamp::CreatedMsEcho => &self.clamped_echo,
            NonEditUpdateTimestampClamp::FutureSkew => &self.clamped_future_skew,
        };
        ctr.fetch_add(1, Ordering::Relaxed) + 1
    }

    fn snapshot(&self) -> NonEditUpdateTimestampMetricsSnapshot {
        NonEditUpdateTimestampMetricsSnapshot {
            accepted_at_ms: self.accepted_at_ms.load(Ordering::Relaxed),
            fallback_missing: self.fallback_missing.load(Ordering::Relaxed),
            clamped_invalid: self.clamped_invalid.load(Ordering::Relaxed),
            clamped_echo: self.clamped_echo.load(Ordering::Relaxed),
            clamped_future_skew: self.clamped_future_skew.load(Ordering::Relaxed),
        }
    }
}

/// Resolves `edited_at` (and `InboundEnvelope.occurred_at`) for a gateway `message`
/// `update` change.
///
/// Real user edits carry `ch.edited_ms` from the gateway journal (`im.md`), which is
/// preserved verbatim. Non-edit content snapshot updates (e.g. card refreshes or
/// streaming chunks) omit `ch.edited_ms`; because `channel.v2` has no separate
/// `MessageContentUpdated` event, the plugin still emits `MessageEdited` to keep
/// stored content fresh, but never falls back to `msg.edited_ms` (which may belong to
/// an unrelated earlier edit on the hydrated snapshot) or to a `created_ms`-echoed /
/// non-positive / future-skewed `ch.at_ms`. Past gateway observation timestamps from
/// `ch.at_ms` (`0 < at_ms <= feeder_entered_ms`, distinct from `msg.created_ms`) are
/// preserved verbatim so genuine catch-up and upstream transit lag reach Hub metrics.
fn resolve_message_update_timestamp(
    ch_edited_ms: Option<i64>,
    ch_at_ms: Option<i64>,
    msg_created_ms: i64,
    feeder_entered_ms: i64,
) -> (TimestampMs, Option<NonEditUpdateTimestampClamp>) {
    if let Some(edited_ms) = ch_edited_ms.filter(|&t| t > 0) {
        return (TimestampMs::new(edited_ms), None);
    }
    match ch_at_ms {
        None => (TimestampMs::new(feeder_entered_ms), Some(NonEditUpdateTimestampClamp::Missing)),
        Some(t) if t <= 0 => (TimestampMs::new(feeder_entered_ms), Some(NonEditUpdateTimestampClamp::Invalid)),
        Some(t) if msg_created_ms > 0 && t == msg_created_ms => {
            (TimestampMs::new(feeder_entered_ms), Some(NonEditUpdateTimestampClamp::CreatedMsEcho))
        }
        Some(t) if t > feeder_entered_ms => {
            (TimestampMs::new(feeder_entered_ms), Some(NonEditUpdateTimestampClamp::FutureSkew))
        }
        Some(observed_ms) => (TimestampMs::new(observed_ms), None),
    }
}

/// Prefix for deterministic offset cursors emitted by `org.root` local pagination.
const DIR_OFFSET_PREFIX: &str = "off:";

/// Prefix for composite sub-page slice cursors emitted by `org.department` pagination.
const DIR_PAGE_PREFIX: &str = "pg:";

/// Prefix for raw gateway cursor tokens emitted by `org.department` pagination.
const DIR_GW_PREFIX: &str = "gw:";

/// Test-only injection point: pluggable monotonic clock for the background fallback reaction
/// worker so integration tests can drive timeout, cooldown, and sliding-window caps
/// deterministically without sleeping. Not part of the supported public plugin API.
#[doc(hidden)]
pub trait ReactionClock: Send + Sync + 'static {
    fn now(&self) -> Instant;
    fn sleep_until(&self, deadline: Instant) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>>;
}

struct SystemReactionClock;

impl ReactionClock for SystemReactionClock {
    fn now(&self) -> Instant {
        Instant::now()
    }

    fn sleep_until(&self, deadline: Instant) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
        Box::pin(tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)))
    }
}

/// Unified `channel.v2` [`ChannelDriver`] for Feishu / Lark via `openlark-gateway`.
pub struct OpenLarkDriver {
    pub(crate) settings: Settings,
    pub(crate) link: Arc<Link>,
    http: reqwest::Client,
    idem: Arc<Mutex<IdemStore>>,
    inbound_dedup: Arc<Mutex<InboundDedupStore>>,
    pacer: Arc<Mutex<AccountPacer>>,
    name_book: Arc<Mutex<NameBook>>,
    bg_name_sem: Arc<Semaphore>,
    bg_chat_sem: Arc<Semaphore>,
    stop_rx: watch::Receiver<bool>,
    self_org_cache: Arc<Mutex<Option<OrgMemberProfile>>>,
    stream_hub: Arc<Mutex<StreamHub>>,
    stream_notify: Arc<Notify>,
    chat_ready_notify: Arc<Notify>,
    barrier_tx: mpsc::Sender<tokio::sync::oneshot::Sender<()>>,
    reaction_flush_tx: mpsc::Sender<tokio::sync::oneshot::Sender<()>>,
    subs: Arc<Mutex<HashMap<SubscriptionId, Arc<Mutex<SubAckState>>>>>,
    sub_seq: AtomicU64,
    enabled_caps: Arc<Mutex<Option<HashSet<CapabilityKey>>>>,
    chat_map: Arc<ChatMapStore>,
    space_cache: Arc<Mutex<HashMap<String, SpaceCacheEntry>>>,
    reaction_snapshots: Arc<Mutex<ReactionSnapshotCache>>,
    recent_plugin_reactions: Arc<Mutex<VecDeque<RecentPluginReaction>>>,
    reaction_worker_state: Arc<std::sync::Mutex<ReactionWorkerState>>,
    reaction_worker_notify: Arc<Notify>,
    reaction_clock: Arc<dyn ReactionClock>,
    non_edit_update_timestamp_metrics: NonEditUpdateTimestampMetrics,
    inflight_chats: Arc<InflightMap<SpaceMetadata>>,
    inflight_resolves: InflightMap<String>,
    started_at_ms: TimestampMs,
}

impl OpenLarkDriver {
    fn enrich_self_principal(&self, principal: &mut PrincipalRef) {
        if let Some(identity) = self.link.state().identity.as_ref() {
            let self_ref = map::principal_ref(&identity.user, None);
            map::enrich_self_principal_keys(principal, &self_ref);
        }
    }

    /// Starts the single shared gateway link and background change-stream feeder.
    pub fn start(settings: Settings, stop: watch::Receiver<bool>) -> Arc<Self> {
        Self::start_with_reaction_clock(settings, stop, Arc::new(SystemReactionClock))
    }

    /// Test-only injection point that starts [`OpenLarkDriver`] with an explicit
    /// [`ReactionClock`] for the background reaction worker.
    #[doc(hidden)]
    pub fn start_with_reaction_clock(
        settings: Settings,
        stop: watch::Receiver<bool>,
        reaction_clock: Arc<dyn ReactionClock>,
    ) -> Arc<Self> {
        let (changes_tx, changes_rx) = mpsc::channel(GATEWAY_CHANGES_CHANNEL_CAP);
        let (barrier_tx, barrier_rx) = mpsc::channel(32);
        let (reaction_flush_tx, reaction_flush_rx) = mpsc::channel(FALLBACK_REACTION_FLUSH_CHANNEL_CAP);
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
        let name_book =
            Arc::new(Mutex::new(NameBook::open_with_miss_ttl(&settings.data, settings.timing.sender_miss_ttl)));
        let bg_name_sem = Arc::new(Semaphore::new(crate::name_book::BG_NAME_CONCURRENCY_MAX));
        let bg_chat_sem = Arc::new(Semaphore::new(BG_CHAT_FETCH_CONCURRENCY_MAX));
        let stop_rx = stop.clone();
        let chat_map = Arc::new(ChatMapStore::open_with_ttls(
            &settings.data,
            crate::chat_map::DIRECT_CACHE_TTL,
            settings.timing.oc_miss_retry,
        ));
        let driver = Arc::new(Self {
            settings,
            link,
            http,
            idem,
            inbound_dedup,
            pacer,
            name_book,
            bg_name_sem,
            bg_chat_sem,
            stop_rx,
            self_org_cache: Arc::new(Mutex::new(None)),
            stream_hub: Arc::new(Mutex::new(StreamHub::default())),
            stream_notify: Arc::new(Notify::new()),
            chat_ready_notify: Arc::new(Notify::new()),
            barrier_tx,
            reaction_flush_tx,
            subs: Arc::new(Mutex::new(HashMap::new())),
            sub_seq: AtomicU64::new(1),
            enabled_caps: Arc::new(Mutex::new(initial_enabled)),
            chat_map,
            space_cache: Arc::new(Mutex::new(HashMap::new())),
            reaction_snapshots: Arc::new(Mutex::new(ReactionSnapshotCache::default())),
            recent_plugin_reactions: Arc::new(Mutex::new(VecDeque::new())),
            reaction_worker_state: Arc::new(std::sync::Mutex::new(ReactionWorkerState::default())),
            reaction_worker_notify: Arc::new(Notify::new()),
            reaction_clock,
            non_edit_update_timestamp_metrics: NonEditUpdateTimestampMetrics::default(),
            inflight_chats: Arc::new(std::sync::Mutex::new(HashMap::new())),
            inflight_resolves: std::sync::Mutex::new(HashMap::new()),
            started_at_ms: TimestampMs::now_utc(),
        });

        tokio::spawn(driver.clone().run_feeder(changes_rx, barrier_rx, stop.clone()));
        tokio::spawn(driver.clone().run_reaction_worker(reaction_flush_rx, stop));
        driver
    }

    pub fn reaction_worker_metrics(&self) -> ReactionWorkerMetricsSnapshot {
        self.reaction_worker_state.lock().unwrap_or_else(|e| e.into_inner()).metrics
    }

    pub fn non_edit_update_timestamp_metrics(&self) -> NonEditUpdateTimestampMetricsSnapshot {
        self.non_edit_update_timestamp_metrics.snapshot()
    }

    pub async fn flush_reaction_worker(&self) {
        let (tx, rx) = tokio::sync::oneshot::channel();
        if self.reaction_flush_tx.send(tx).await.is_ok() {
            let _ = rx.await;
        }
    }

    /// Returns the currently signed-in Feishu account identity, or `NotReady` before first hello.
    pub(crate) fn identity(&self) -> Result<Identity, ChannelError> {
        self.link.state().identity.ok_or_else(|| {
            ChannelError::simple(ChannelErrorCode::NotReady, RetryDirective::Backoff, ErrorScope::Connection)
        })
    }

    /// Calls a gateway RPC over the single shared connection and annotates `ErrorCode::Scope`
    /// failures with the required scope name.
    pub(crate) async fn gw_scoped<T: DeserializeOwned>(
        &self,
        method: &'static str,
        params: Value,
        expected_scope: Option<&str>,
    ) -> Result<T, ChannelError> {
        match self.link.call::<T>(method, params).await {
            Ok(v) => Ok(v),
            Err(e) => Err(self.gw_err_with(e, NotFoundKind::Message, expected_scope).await),
        }
    }

    /// Converts a [`GwError`] into [`ChannelError`], triggering a fast session recheck on `session`.
    pub(crate) async fn gw_err_with(
        &self,
        err: GwError,
        not_found: NotFoundKind,
        expected_scope: Option<&str>,
    ) -> ChannelError {
        if err.code() == Some("session") {
            let _ = self.link.check().await;
            if self.link.state().session == Session::Locked {
                return ChannelError::simple(
                    ChannelErrorCode::SessionLocked,
                    RetryDirective::Never,
                    ErrorScope::Connection,
                )
                .with_platform_raw_code("session");
            }
        }
        map::map_gw_error(err, not_found, expected_scope)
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
        let write_policy = base_write_policy(st);
        let (upstream, upstream_reason) = if st.status != LinkStatus::Up {
            (UpstreamState::Down, None)
        } else if let Some(up) = st.upstream.as_ref() {
            let state = match up.status.as_str() {
                "ok" => UpstreamState::Ok,
                "degraded" => UpstreamState::Degraded,
                "down" => UpstreamState::Down,
                _ => UpstreamState::Degraded,
            };
            (state, up.reason.clone())
        } else if st.push_connected == Some(false) {
            (UpstreamState::Degraded, Some("push_disconnected".to_string()))
        } else {
            (UpstreamState::Ok, None)
        };
        let (auth_state, detail) = match (st.status, st.session) {
            (LinkStatus::Refused, _) => (AuthState::AuthRequired, Some("gateway_credential_refused".to_string())),
            (_, Session::Expired) => (AuthState::AuthRequired, Some("session_expired".to_string())),
            (_, Session::Locked) => (AuthState::Locked, Some("session_locked".to_string())),
            (LinkStatus::Up, Session::Ok) => match upstream {
                UpstreamState::Ok => (AuthState::Ready, None),
                UpstreamState::Degraded | UpstreamState::Down => {
                    (AuthState::Degraded, upstream_reason.or_else(|| Some("upstream_degraded".to_string())))
                }
            },
            (LinkStatus::Connecting | LinkStatus::Down, Session::Ok) => {
                (AuthState::Degraded, Some("gateway_disconnected".to_string()))
            }
        };
        (auth_state, write_policy, upstream, detail)
    }

    /// Classifies the signed-in account's tenant strictly from verified gateway evidence.
    fn classify_tenant(&self, identity: &Identity) -> TenantInfo {
        map::classify_tenant(identity)
    }

    /// `openlark-gateway` operates exclusively with delegated user credentials (`identities: ["self"]`).
    fn account_mode_of(_identity: &Identity) -> AccountMode {
        AccountMode::DelegatedUser
    }

    /// Computes the dynamic capability matrix gated strictly by `account_mode ∩ tenant ∩ features ∩ scopes ∩ write_policy ∩ user config`.
    async fn compute_capabilities(&self, st: &LinkState, write_policy: WritePolicy) -> ChannelCapabilities {
        let account_mode = st.identity.as_ref().map(Self::account_mode_of).unwrap_or(AccountMode::DelegatedUser);
        let tenant_kind = st.identity.as_ref().map(|id| self.classify_tenant(id).kind).unwrap_or(TenantKind::Unknown);
        let enabled = self.enabled_caps.lock().await.clone();
        build_capabilities(st, account_mode, write_policy, tenant_kind, enabled.as_ref())
    }

    /// True when `key` is permitted by the Hub-configured capability allowlist (or no allowlist has
    /// been applied yet).
    async fn is_capability_enabled(&self, key: CapabilityKey) -> bool {
        self.enabled_caps.lock().await.as_ref().is_none_or(|set| set.contains(&key))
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
    /// - Tier 4a/4b (`MemberScan` / `MentionWindow`) NEVER block the realtime path; when Tier 1/2/3
    ///   cannot resolve within the shared realtime budget, they run bounded in the background and
    ///   failures/timeouts populate an in-memory negative cache so repeated messages don't re-scan.
    async fn resolve_sender_name_until(
        &self,
        space_id: &str,
        sender: &mut PrincipalRef,
        mentions: &[GwMention],
        created_ms: i64,
        deadline: Instant,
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

        let sender_id = sender.id.as_str().to_string();

        // Fast memory/roster paths: Tier 3 positive cache, in-memory negative cache, or active bg scan.
        {
            let mut book = self.name_book.lock().await;
            if let Some(cached) = book.lookup(&sender_id) {
                sender.display_name = Some(cached);
                sender.name_source = Some(NameResolutionSource::CachedRoster);
                return;
            }
            if book.is_negatively_cached(&sender_id, Instant::now()) || book.is_bg_lookup_inflight(&sender_id) {
                sender.name_source = Some(NameResolutionSource::Unresolved);
                return;
            }
        }

        let st = self.link.state();
        let dir_allowed = self.is_capability_enabled(CapabilityKey::Directory).await
            && st.has_feature("org.v1")
            && st.has_scope("people.read");

        // Tier 1: authoritative directory lookup (`people.batch`) — ONLY network call allowed on the
        // realtime path, strictly bounded by the remaining shared feeder enrichment budget.
        let mut tried_directory = false;
        let remaining = deadline.saturating_duration_since(Instant::now());
        if dir_allowed && !remaining.is_zero() {
            match tokio::time::timeout(
                remaining,
                self.link.call::<People>("people.batch", json!({ "users": [&sender_id] })),
            )
            .await
            {
                Ok(Ok(people)) => {
                    tried_directory = true;
                    if let Some(person) = people.people.into_iter().find(|p| p.user.id == sender_id) {
                        let resolved =
                            map::principal_ref_with_source(&person.user, None, NameResolutionSource::Directory);
                        if sender.avatar_url.is_none() {
                            sender.avatar_url = resolved.avatar_url;
                        }
                        if sender.avatar_asset_id.is_none() {
                            sender.avatar_asset_id = resolved.avatar_asset_id;
                        }
                        if let Some(name) = resolved.display_name {
                            sender.display_name = Some(name.clone());
                            sender.name_source = Some(NameResolutionSource::Directory);
                            self.name_book.lock().await.record(&sender_id, &name, NameResolutionSource::Directory);
                            return;
                        }
                    }
                }
                Ok(Err(_)) => {
                    tried_directory = true;
                }
                Err(_elapsed) => {
                    tracing::debug!(
                        sender_id = %sender_id,
                        "realtime people.batch exceeded residual enrichment budget; handing off to background warmup"
                    );
                }
            }
        }

        // Realtime path NEVER blocks on Tier 4a/4b scans; emit Unresolved promptly and warm asynchronously.
        sender.name_source = Some(NameResolutionSource::Unresolved);

        let can_bg_dir = dir_allowed && !tried_directory;
        let can_bg_members =
            st.has_feature("chat_members.v1") && st.has_scope("chats.read") && is_valid_opaque_id(space_id);
        let can_bg_mentions =
            st.has_feature("history_time.v1") && st.has_scope("messages.read") && is_valid_opaque_id(space_id);

        if !can_bg_dir && !can_bg_members && !can_bg_mentions {
            self.name_book.lock().await.record_miss(&sender_id, Instant::now());
            return;
        }

        {
            let mut book = self.name_book.lock().await;
            if let Some(cached) = book.lookup(&sender_id) {
                sender.display_name = Some(cached);
                sender.name_source = Some(NameResolutionSource::CachedRoster);
                return;
            }
            if book.is_negatively_cached(&sender_id, Instant::now()) || !book.try_begin_bg_lookup(&sender_id) {
                return;
            }
        }

        let link = Arc::clone(&self.link);
        let name_book = Arc::clone(&self.name_book);
        let bg_name_sem = Arc::clone(&self.bg_name_sem);
        let mut stop_rx = self.stop_rx.clone();
        let space_id_owned = space_id.to_string();

        tokio::spawn(async move {
            let mut lookup_guard = BgNameLookupGuard::new(Arc::clone(&name_book), sender_id.clone());
            enum BgLookupResult {
                Stopped,
                Resolved,
                NotFoundOrTimedOut,
            }

            let res = async {
                let _permit = tokio::select! {
                    biased;
                    () = wait_for_stop(&mut stop_rx) => return BgLookupResult::Stopped,
                    acquired = bg_name_sem.acquire_owned() => match acquired {
                        Ok(p) => p,
                        Err(_) => return BgLookupResult::Stopped,
                    },
                };

                tokio::select! {
                    biased;
                    () = wait_for_stop(&mut stop_rx) => BgLookupResult::Stopped,
                    out = tokio::time::timeout(
                        BG_NAME_LOOKUP_TIMEOUT,
                        run_bg_sender_name_tiers(
                            &link,
                            &name_book,
                            &space_id_owned,
                            &sender_id,
                            created_ms,
                            can_bg_dir,
                            can_bg_members,
                            can_bg_mentions,
                        ),
                    ) => match out {
                        Ok(true) => BgLookupResult::Resolved,
                        Ok(false) | Err(_) => BgLookupResult::NotFoundOrTimedOut,
                    },
                }
            }
            .await;

            let mut book = name_book.lock().await;
            if matches!(res, BgLookupResult::NotFoundOrTimedOut) {
                book.record_miss(&sender_id, Instant::now());
            }
            book.finish_bg_lookup(&sender_id);
            lookup_guard.disarm();
        });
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
        if st.status == LinkStatus::Refused {
            return Err(ChannelError::simple(
                ChannelErrorCode::AuthRevoked,
                RetryDirective::Never,
                ErrorScope::Connection,
            )
            .with_platform_raw_code("gateway_credential_refused"));
        }
        if !st.has_live_hello() {
            tracing::debug!(
                status = ?st.status,
                has_conn = st.conn.is_some(),
                "openlark write guard deferred write before live gateway hello"
            );
            return Err(ChannelError::simple(
                ChannelErrorCode::UpstreamUnavailable,
                RetryDirective::Backoff,
                ErrorScope::Connection,
            )
            .with_platform_raw_code("gateway_disconnected"));
        }
        let (auth_state, write_policy, _, _) = self.compute_runtime_state(&st).await;
        match auth_state {
            AuthState::AuthRequired => {
                return Err(ChannelError::simple(
                    ChannelErrorCode::AuthExpired,
                    RetryDirective::Never,
                    ErrorScope::Connection,
                ));
            }
            AuthState::Locked => {
                return Err(ChannelError::simple(
                    ChannelErrorCode::SessionLocked,
                    RetryDirective::Never,
                    ErrorScope::Connection,
                ));
            }
            AuthState::Ready | AuthState::Degraded => {}
        }
        if write_policy == WritePolicy::Forbidden {
            return Err(ChannelError::write_forbidden());
        }
        let id = st.identity.clone().ok_or_else(|| {
            ChannelError::simple(ChannelErrorCode::NotReady, RetryDirective::Backoff, ErrorScope::Connection)
        })?;
        let actual_mode = Self::account_mode_of(&id);
        if expected_mode != actual_mode || expected_sender.as_str() != id.user.id {
            return Err(ChannelError::account_changed(expected_mode, actual_mode));
        }
        Ok((id, st, write_policy))
    }

    async fn push_inbound_event(&self, event: InboundEvent, occurred_at: TimestampMs) {
        let now_ms = TimestampMs::now_utc().as_i64();
        self.push_inbound_event_timed(event, occurred_at, now_ms, FeederStageTimings::default()).await;
    }

    async fn push_inbound_event_timed(
        &self,
        event: InboundEvent,
        occurred_at: TimestampMs,
        feeder_entered_ms: i64,
        mut stages: FeederStageTimings,
    ) {
        let push_started = Instant::now();
        let received_at = TimestampMs::new(feeder_entered_ms);
        let mut hub = self.stream_hub.lock().await;
        let next_id = hub.head_pos.saturating_add(1);
        let env = InboundEnvelope {
            event_id: EventId::from(format!("ol-ev-{next_id}")),
            cursor: None,
            occurred_at,
            time_precision_ms: TIME_PRECISION_MS,
            received_at,
            payload: event,
        };
        hub.push(env);
        stages.queue_push_ms = push_started.elapsed().as_millis() as u64;
        let emitted_ms = TimestampMs::now_utc().as_i64();
        let total_lag_ms = if occurred_at.as_i64() > 0 { emitted_ms.saturating_sub(occurred_at.as_i64()) } else { 0 };
        let lag_meta = (total_lag_ms > FEEDER_LAG_WARN_THRESHOLD_MS)
            .then(|| hub.events.back().and_then(|s| inbound_event_log_meta(&s.envelope.payload)))
            .flatten();
        drop(hub);
        self.stream_notify.notify_waiters();

        if let Some((kind, space_id, msg_id)) = lag_meta {
            let upstream_before_feeder_ms = feeder_entered_ms.saturating_sub(occurred_at.as_i64());
            let slowest_stage = stages.slowest_stage(upstream_before_feeder_ms);
            tracing::warn!(
                kind,
                %space_id,
                %msg_id,
                occurred_at_ms = occurred_at.as_i64(),
                received_at_ms = received_at.as_i64(),
                emitted_at_ms = emitted_ms,
                total_lag_ms,
                upstream_before_feeder_ms,
                space_lookup_ms = stages.space_lookup_ms,
                sender_lookup_ms = stages.sender_lookup_ms,
                content_map_ms = stages.content_map_ms,
                queue_push_ms = stages.queue_push_ms,
                slowest_stage,
                "openlark feeder emitted inbound event >30s after occurred_at"
            );
        }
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
        let mut pending_chats = PendingChatQueue::default();
        let mut pending_tick = tokio::time::interval(PENDING_CHAT_RETRY_TICK);
        pending_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        pending_tick.tick().await;

        // Try initial subscription immediately if link is already up.
        self.maybe_subscribe_gateway(&mut subscribed_conn_ptr, &mut last_auth_pair).await;

        loop {
            tokio::select! {
                biased;
                _ = stop.changed() => break,
                changed = link_watch.changed() => {
                    if changed.is_err() {
                        break;
                    }
                    self.maybe_subscribe_gateway(&mut subscribed_conn_ptr, &mut last_auth_pair).await;
                    if !pending_chats.is_empty() {
                        self.flush_and_maintain_pending_chats(&mut pending_chats).await;
                    }
                }
                () = self.chat_ready_notify.notified(), if !pending_chats.is_empty() => {
                    self.flush_and_maintain_pending_chats(&mut pending_chats).await;
                }
                _ = pending_tick.tick(), if !pending_chats.is_empty() => {
                    self.flush_and_maintain_pending_chats(&mut pending_chats).await;
                }
                maybe_batch = changes_rx.recv() => {
                    let Some(mut batch) = maybe_batch else { break };
                    while batch.len() < GATEWAY_CHANGES_COALESCE_MAX {
                        let Ok(more) = changes_rx.try_recv() else { break };
                        batch.extend(more);
                    }
                    self.ingest_gateway_changes(batch, &mut pending_chats).await;
                }
                maybe_barrier = barrier_rx.recv() => {
                    let Some(tx) = maybe_barrier else { break };
                    let mut drained_frames = 0usize;
                    let mut coalesced = Vec::new();
                    while drained_frames < GATEWAY_CHANGES_CHANNEL_CAP {
                        let Ok(batch) = changes_rx.try_recv() else { break };
                        drained_frames += 1;
                        coalesced.extend(batch);
                        if coalesced.len() >= GATEWAY_CHANGES_COALESCE_MAX {
                            self.ingest_gateway_changes(std::mem::take(&mut coalesced), &mut pending_chats).await;
                        }
                    }
                    if !coalesced.is_empty() {
                        self.ingest_gateway_changes(coalesced, &mut pending_chats).await;
                    }
                    if !pending_chats.is_empty() {
                        self.flush_and_maintain_pending_chats(&mut pending_chats).await;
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
        if !st.has_feature("changes.v1") {
            return;
        }
        let kinds = subscribe_change_kinds(&st);
        if kinds.is_empty() {
            return;
        }
        let ptr = Arc::as_ptr(&conn) as usize;
        if *subscribed_conn_ptr == Some(ptr) {
            return;
        }

        let after = self.stream_hub.lock().await.last_gw_seq;
        let params = if after > 0 {
            json!({ "after": after, "kinds": kinds })
        } else {
            json!({ "from_head": true, "kinds": kinds })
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
                        from_ms: TimestampMs::new(now.as_i64().saturating_sub(DEFAULT_GAP_LOOKBACK_MS)),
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

    fn reaction_hydrate_timeout(&self) -> Duration {
        self.settings.timing.reaction_hydrate_timeout.min(self.settings.timing.call_timeout)
    }

    async fn ingest_gateway_changes(&self, batch: Vec<Change>, pending_chats: &mut PendingChatQueue) {
        if batch.is_empty() {
            if !pending_chats.is_empty() {
                self.flush_and_maintain_pending_chats(pending_chats).await;
            }
            return;
        }
        let batch_entered_ms = TimestampMs::now_utc().as_i64();
        let max_seq = batch.iter().map(|ch| ch.seq).max().unwrap_or(0);
        if max_seq > 0 {
            let mut hub = self.stream_hub.lock().await;
            if max_seq > hub.last_gw_seq {
                hub.last_gw_seq = max_seq;
            }
        }
        let self_id = self.link.state().identity.map(|i| i.user.id).unwrap_or_default();
        let mut batch_chats: HashMap<String, String> = HashMap::new();
        let mut deferred_msgs: HashSet<String> = HashSet::new();
        let mut deferred_ops: Vec<DeferredBatchReaction> = Vec::new();

        // Pass 1: process live messages, gaps, and independent known-chat structured reactions first
        // without blocking `run_feeder` on `messages.get` or `reactions.list`. Any chatless structured
        // reaction, same-message reaction arriving behind a deferred entry, or unstructured fallback
        // update is offloaded to `run_reaction_worker` after Pass 1.
        for ch in batch {
            let occurred_at = ch.at_ms.map(TimestampMs::new).unwrap_or_else(TimestampMs::now_utc);
            match ch.kind.as_str() {
                "message" => {
                    let msg_id = ch
                        .message_id
                        .as_deref()
                        .or_else(|| ch.message.as_ref().and_then(|m| m.get("id")).and_then(Value::as_str))
                        .filter(|s| is_valid_opaque_id(s))
                        .map(str::to_string);
                    let chat_id = ch
                        .chat
                        .as_ref()
                        .map(|c| c.id())
                        .or_else(|| ch.message.as_ref().and_then(|m| m.get("chat")).and_then(Value::as_str))
                        .filter(|s| is_valid_opaque_id(s))
                        .map(str::to_string);
                    if let (Some(mid), Some(cid)) = (msg_id, chat_id) {
                        batch_chats.insert(mid, cid);
                    }
                    self.ingest_message_change(ch, &self_id, occurred_at, batch_entered_ms, pending_chats).await;
                }
                "chat" => {
                    self.ingest_chat_change(ch, occurred_at, batch_entered_ms, pending_chats).await;
                }
                "reaction" => {
                    let Some(msg_id) = ch.message_id.as_deref().filter(|s| is_valid_opaque_id(s)) else {
                        continue;
                    };
                    let mut worker_tracked = false;
                    let mut cached_chat = None;
                    if ch.chat.is_none() || !deferred_msgs.contains(msg_id) {
                        let st = self.reaction_worker_state.lock().unwrap_or_else(|e| e.into_inner());
                        worker_tracked = st.is_tracked(msg_id);
                        cached_chat = st.lookup_chat(msg_id);
                    }
                    let internal_chat = ch
                        .chat
                        .as_ref()
                        .map(|c| c.id().to_string())
                        .filter(|s| is_valid_opaque_id(s))
                        .or_else(|| batch_chats.get(msg_id).cloned())
                        .or(cached_chat);
                    if let Some(rx) = ch.reaction {
                        let must_defer = deferred_msgs.contains(msg_id) || worker_tracked;
                        if let Some(chat_id) = internal_chat.as_deref().filter(|_| !must_defer) {
                            self.ingest_structured_reaction(
                                chat_id,
                                msg_id,
                                rx,
                                ch.mine,
                                &self_id,
                                occurred_at,
                                batch_entered_ms,
                                Some(pending_chats),
                            )
                            .await;
                        } else {
                            deferred_msgs.insert(msg_id.to_string());
                            deferred_ops.push(DeferredBatchReaction::Structured {
                                msg_id: msg_id.to_string(),
                                chat: internal_chat,
                                delta: Box::new(DeferredStructuredReaction { rx, ch_mine: ch.mine, occurred_at }),
                            });
                        }
                    } else {
                        if !is_decimal_id(msg_id) {
                            tracing::debug!(
                                message_id = %msg_id,
                                "skipping fallback reactions.list for non-decimal message id"
                            );
                            continue;
                        }
                        deferred_msgs.insert(msg_id.to_string());
                        deferred_ops.push(DeferredBatchReaction::Fallback {
                            msg_id: msg_id.to_string(),
                            chat: internal_chat,
                            occurred_at,
                        });
                    }
                }
                "gap" => {
                    let now = Instant::now();
                    let affected_spaces = if ch.chats.is_empty() {
                        GapScope::All
                    } else {
                        let st = self.link.state();
                        let can_fetch_chats = st.has_feature("im.v1") && st.has_scope("chats.read");
                        let mut spaces = Vec::with_capacity(ch.chats.len());
                        let mut has_unresolved = false;
                        for chat_id in ch.chats {
                            if !is_valid_opaque_id(&chat_id) || map::is_open_chat_id(&chat_id) || !can_fetch_chats {
                                spaces.push(RemoteSpaceId::from(chat_id));
                            } else if let Some(ext) = self.lookup_cached_external_space_id(&chat_id, now).await {
                                spaces.push(RemoteSpaceId::from(ext));
                            } else {
                                let _ = self.maybe_spawn_bg_chat_fetch(&chat_id, now);
                                has_unresolved = true;
                            }
                        }
                        if has_unresolved { GapScope::All } else { GapScope::List { spaces } }
                    };
                    let to_ms = occurred_at;
                    let from_ms = TimestampMs::new(to_ms.as_i64().saturating_sub(DEFAULT_GAP_LOOKBACK_MS));
                    self.push_inbound_event_timed(
                        InboundEvent::StreamGap(StreamGapEvent {
                            reason: StreamGapReason::UpstreamReconnect,
                            affected_spaces,
                            from_ms,
                            to_ms,
                        }),
                        occurred_at,
                        batch_entered_ms,
                        FeederStageTimings::default(),
                    )
                    .await;
                }
                _ => {}
            }
        }
        if !pending_chats.is_empty() {
            self.flush_and_maintain_pending_chats(pending_chats).await;
        }
        if batch_chats.is_empty() && deferred_ops.is_empty() {
            return;
        }
        let has_deferred = !deferred_ops.is_empty();
        let mut backfilled_any = false;
        {
            let mut st = self.reaction_worker_state.lock().unwrap_or_else(|e| e.into_inner());
            for (mid, cid) in &batch_chats {
                backfilled_any |= st.record_msg_chat(mid, cid);
            }
            for op in deferred_ops {
                st.enqueue(op);
            }
            for (mid, cid) in &batch_chats {
                backfilled_any |= st.record_msg_chat(mid, cid);
            }
        }
        if has_deferred || backfilled_any {
            self.reaction_worker_notify.notify_one();
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn ingest_structured_reaction(
        &self,
        internal_chat: &str,
        msg_id: &str,
        rx: GwReactionChange,
        ch_mine: bool,
        self_id: &str,
        occurred_at: TimestampMs,
        feeder_entered_ms: i64,
        pending_chats: Option<&mut PendingChatQueue>,
    ) {
        let emoji_raw = rx.emoji.trim();
        if emoji_raw.is_empty() {
            return;
        }
        let op = match rx.action.trim().to_ascii_lowercase().as_str() {
            "remove" | "delete" => ReactionOp::Remove,
            _ => ReactionOp::Add,
        };
        let is_add = matches!(op, ReactionOp::Add);
        let is_mine = rx.mine || ch_mine || (!self_id.is_empty() && rx.user.id.trim() == self_id);
        if let Some(name) = map::display(&rx.user)
            && !rx.user.id.trim().is_empty()
        {
            self.name_book.lock().await.record(rx.user.id.trim(), &name, NameResolutionSource::MessageInline);
        }
        self.reaction_snapshots.lock().await.apply_delta(msg_id, emoji_raw, op, &rx.user, rx.at_ms, is_mine);
        let mut actor = map::principal_ref(&rx.user, None);
        if is_mine && let Some(identity) = self.link.state().identity.as_ref() {
            let self_ref = map::principal_ref(&identity.user, None);
            map::enrich_self_principal_keys(&mut actor, &self_ref);
            if actor.display_name.is_none()
                && let Some(name) = self_ref.display_name
            {
                actor.display_name = Some(name);
                actor.name_source = Some(NameResolutionSource::MessageInline);
            }
            if actor.avatar_url.is_none() {
                actor.avatar_url = self_ref.avatar_url;
            }
            if actor.avatar_asset_id.is_none() {
                actor.avatar_asset_id = self_ref.avatar_asset_id;
            }
        }
        if actor.display_name.is_none() {
            let uid = rx.user.id.trim();
            if is_valid_opaque_id(uid)
                && let Some(name) = self.name_book.lock().await.lookup(uid)
            {
                actor.display_name = Some(name);
                actor.name_source = Some(NameResolutionSource::CachedRoster);
            }
        }
        // Consume any matching outbound echo token whenever `is_mine`, even if `rx.auto` is true,
        // so a stale token never misclassifies a later manual click within `PLUGIN_REACTION_ECHO_TTL`.
        let plugin_echo = is_mine && self.consume_recent_plugin_reaction(msg_id, emoji_raw, is_add).await;
        let actor_origin = if rx.auto || plugin_echo {
            ActorOrigin::SelfViaPlugin { idempotency_key: None }
        } else if is_mine {
            ActorOrigin::SelfManual
        } else {
            ActorOrigin::Peer
        };
        let rx_occurred_at = rx.at_ms.map(TimestampMs::new).unwrap_or(occurred_at);
        if let Some(pending) = pending_chats {
            let deadline = Instant::now() + self.settings.timing.realtime_enrich_budget;
            let space_started = Instant::now();
            let resolution = self.resolve_realtime_space_id_for_queue(internal_chat, deadline, pending).await;
            let space_lookup_ms = space_started.elapsed().as_millis() as u64;
            match resolution {
                RealtimeSpaceResolution::Ready(space_id) => {
                    if let Some(queued) = pending.take_chat(internal_chat) {
                        let _ = self.flush_pending_chat(internal_chat, &space_id, queued).await;
                    }
                    self.emit_reaction_changed(
                        space_id,
                        msg_id,
                        actor,
                        actor_origin,
                        emoji::lark_key_to_emoji_ref(emoji_raw),
                        op,
                        rx_occurred_at,
                        feeder_entered_ms,
                        space_lookup_ms,
                    )
                    .await;
                }
                RealtimeSpaceResolution::Pending => {
                    self.stage_pending_chat_event(
                        pending,
                        internal_chat,
                        PendingChatEvent {
                            kind: PendingChatEventKind::Reaction {
                                msg_id: msg_id.to_string(),
                                actor,
                                actor_origin,
                                emoji: emoji::lark_key_to_emoji_ref(emoji_raw),
                                op,
                            },
                            occurred_at: rx_occurred_at,
                            feeder_entered_ms,
                            staged_at: Instant::now(),
                            space_lookup_ms,
                        },
                        feeder_entered_ms,
                    )
                    .await;
                }
            }
            return;
        }
        let space_id = self.resolve_external_space_id(internal_chat).await;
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

    async fn ingest_message_change(
        &self,
        ch: Change,
        self_id: &str,
        occurred_at: TimestampMs,
        feeder_entered_ms: i64,
        pending_chats: &mut PendingChatQueue,
    ) {
        let deadline = Instant::now() + self.settings.timing.realtime_enrich_budget;
        let op = ch.op.as_deref().unwrap_or("upsert");
        if matches!(op, "recall" | "delete") {
            let internal_chat = ch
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
            if !is_valid_opaque_id(&internal_chat) || !is_valid_opaque_id(&msg_id) {
                return;
            }
            let actor_origin = if ch.mine { ActorOrigin::SelfManual } else { ActorOrigin::Peer };
            let reason = if op == "recall" { DeleteReason::RecalledBySender } else { DeleteReason::Unknown };
            let space_started = Instant::now();
            let resolution = self.resolve_realtime_space_id_for_queue(&internal_chat, deadline, pending_chats).await;
            let space_lookup_ms = space_started.elapsed().as_millis() as u64;
            match resolution {
                RealtimeSpaceResolution::Ready(space_id) => {
                    if let Some(queued) = pending_chats.take_chat(&internal_chat) {
                        let _ = self.flush_pending_chat(&internal_chat, &space_id, queued).await;
                    }
                    self.emit_message_delete(
                        space_id,
                        msg_id,
                        actor_origin,
                        reason,
                        occurred_at,
                        feeder_entered_ms,
                        space_lookup_ms,
                    )
                    .await;
                }
                RealtimeSpaceResolution::Pending => {
                    self.stage_pending_chat_event(
                        pending_chats,
                        &internal_chat,
                        PendingChatEvent {
                            kind: PendingChatEventKind::MessageDelete { msg_id, actor_origin, reason },
                            occurred_at,
                            feeder_entered_ms,
                            staged_at: Instant::now(),
                            space_lookup_ms,
                        },
                        feeder_entered_ms,
                    )
                    .await;
                }
            }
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
            let space_started = Instant::now();
            let resolution = self.resolve_realtime_space_id_for_queue(&msg.chat, deadline, pending_chats).await;
            let space_lookup_ms = space_started.elapsed().as_millis() as u64;
            match resolution {
                RealtimeSpaceResolution::Ready(ext_id) => {
                    if let Some(queued) = pending_chats.take_chat(&msg.chat) {
                        let _ = self.flush_pending_chat(&msg.chat, &ext_id, queued).await;
                    }
                    self.emit_system_notice(&msg, self_id, ext_id, feeder_entered_ms, space_lookup_ms).await;
                }
                RealtimeSpaceResolution::Pending => {
                    let notice_occurred = TimestampMs::new(msg.created_ms);
                    let chat_id = msg.chat.clone();
                    self.stage_pending_chat_event(
                        pending_chats,
                        &chat_id,
                        PendingChatEvent {
                            kind: PendingChatEventKind::SystemNotice {
                                msg: Box::new(msg),
                                self_id: self_id.to_string(),
                            },
                            occurred_at: notice_occurred,
                            feeder_entered_ms,
                            staged_at: Instant::now(),
                            space_lookup_ms,
                        },
                        feeder_entered_ms,
                    )
                    .await;
                }
            }
            return;
        }

        if op == "update" || ch.edited_ms.is_some() {
            let map_started = Instant::now();
            let (new_content, _) = map::message_content(&msg, self_id);
            // `channel.v2` has no separate content-refresh event, so non-edit `op = "update"`
            // changes still emit `MessageEdited` to update stored card/streaming content, using
            // a reliable observation timestamp rather than `msg.edited_ms` or `created_ms`.
            let is_real_edit = ch.edited_ms.is_some_and(|t| t > 0);
            let (edited_at, clamp_reason) =
                resolve_message_update_timestamp(ch.edited_ms, ch.at_ms, msg.created_ms, feeder_entered_ms);
            if let Some(reason) = clamp_reason {
                let count = self.non_edit_update_timestamp_metrics.record_clamp(reason);
                match reason {
                    NonEditUpdateTimestampClamp::Missing => tracing::debug!(
                        msg_id = %msg.id,
                        chat_id = %msg.chat,
                        reason = reason.as_str(),
                        count,
                        created_ms = msg.created_ms,
                        feeder_entered_ms,
                        "non-edit message update omitted at_ms; fell back to feeder_entered_ms"
                    ),
                    NonEditUpdateTimestampClamp::Invalid => tracing::debug!(
                        msg_id = %msg.id,
                        chat_id = %msg.chat,
                        reason = reason.as_str(),
                        count,
                        raw_at_ms = ?ch.at_ms,
                        created_ms = msg.created_ms,
                        feeder_entered_ms,
                        "clamped invalid non-edit message update at_ms to feeder_entered_ms"
                    ),
                    NonEditUpdateTimestampClamp::CreatedMsEcho => tracing::debug!(
                        msg_id = %msg.id,
                        chat_id = %msg.chat,
                        reason = reason.as_str(),
                        count,
                        raw_at_ms = ?ch.at_ms,
                        created_ms = msg.created_ms,
                        feeder_entered_ms,
                        "clamped created_ms-echoed non-edit message update at_ms to feeder_entered_ms"
                    ),
                    NonEditUpdateTimestampClamp::FutureSkew => tracing::debug!(
                        msg_id = %msg.id,
                        chat_id = %msg.chat,
                        reason = reason.as_str(),
                        count,
                        raw_at_ms = ?ch.at_ms,
                        created_ms = msg.created_ms,
                        feeder_entered_ms,
                        "clamped future-skewed non-edit message update at_ms to feeder_entered_ms"
                    ),
                }
            } else if !is_real_edit {
                self.non_edit_update_timestamp_metrics.record_accepted();
            }
            let mut editor = map::principal_ref(&msg.sender, None);
            self.enrich_self_principal(&mut editor);
            let actor_origin =
                if ch.mine || msg.sender.id == self_id { ActorOrigin::SelfManual } else { ActorOrigin::Peer };
            let platform_id = msg.om.as_deref().filter(|s| is_valid_opaque_id(s)).map(PlatformMessageId::from);
            let content_map_ms = map_started.elapsed().as_millis() as u64;
            let space_started = Instant::now();
            let resolution = self.resolve_realtime_space_id_for_queue(&msg.chat, deadline, pending_chats).await;
            let space_lookup_ms = space_started.elapsed().as_millis() as u64;
            match resolution {
                RealtimeSpaceResolution::Ready(ext_id) => {
                    if let Some(queued) = pending_chats.take_chat(&msg.chat) {
                        let _ = self.flush_pending_chat(&msg.chat, &ext_id, queued).await;
                    }
                    self.emit_message_edit(
                        PendingMessageEdit {
                            msg_id: msg.id,
                            platform_id,
                            edited_at,
                            editor,
                            actor_origin,
                            new_content,
                            content_map_ms,
                        },
                        ext_id,
                        feeder_entered_ms,
                        space_lookup_ms,
                    )
                    .await;
                }
                RealtimeSpaceResolution::Pending => {
                    self.stage_pending_chat_event(
                        pending_chats,
                        &msg.chat,
                        PendingChatEvent {
                            kind: PendingChatEventKind::MessageEdit(Box::new(PendingMessageEdit {
                                msg_id: msg.id,
                                platform_id,
                                edited_at,
                                editor,
                                actor_origin,
                                new_content,
                                content_map_ms,
                            })),
                            occurred_at: edited_at,
                            feeder_entered_ms,
                            staged_at: Instant::now(),
                            space_lookup_ms,
                        },
                        feeder_entered_ms,
                    )
                    .await;
                }
            }
            return;
        }

        // Standard new message (`upsert`): suppress WebSocket redeliveries via 1,024-entry
        // persistent SHA-256 receipt window (keyed by immutable internal gateway chat id),
        // then resolve G4 echo attribution via IdemStore + bounded space/sender resolution.
        let dedup_key = format!("{}\0{}", msg.chat, msg.id);
        if self.inbound_dedup.lock().await.begin_or_is_duplicate("msg", &dedup_key) {
            return;
        }
        self.record_inline_names(&msg).await;
        let is_self = ch.mine || msg.sender.id == self_id;
        let mut content_map_ms = 0u64;
        let plugin_idem = if is_self {
            let map_started = Instant::now();
            let (preview_content, _) = map::message_content(&msg, self_id);
            content_map_ms = content_map_ms.saturating_add(map_started.elapsed().as_millis() as u64);
            self.idem.lock().await.lookup_plugin_echo(
                &msg.id,
                msg.om.as_deref(),
                &msg.chat,
                &preview_content.plain_fallback,
            )
        } else {
            None
        };
        let actor_origin =
            map::resolve_actor_origin(if is_self { self_id } else { &msg.sender.id }, self_id, plugin_idem, false);
        let space_started = Instant::now();
        let resolution = self.resolve_realtime_space_id_for_queue(&msg.chat, deadline, pending_chats).await;
        let space_lookup_ms = space_started.elapsed().as_millis() as u64;
        let upsert = PendingMessageUpsert {
            msg: Box::new(msg),
            self_id: self_id.to_string(),
            actor_origin,
            dedup_key,
            content_map_ms,
            enrich_deadline: deadline,
        };
        match resolution {
            RealtimeSpaceResolution::Ready(ext_id) => {
                if let Some(queued) = pending_chats.take_chat(&upsert.msg.chat) {
                    let _ = self.flush_pending_chat(&upsert.msg.chat, &ext_id, queued).await;
                }
                self.emit_message_upsert(upsert, ext_id, deadline, feeder_entered_ms, space_lookup_ms).await;
            }
            RealtimeSpaceResolution::Pending => {
                let chat_id = upsert.msg.chat.clone();
                let msg_occurred = TimestampMs::new(upsert.msg.created_ms);
                self.stage_pending_chat_event(
                    pending_chats,
                    &chat_id,
                    PendingChatEvent {
                        kind: PendingChatEventKind::MessageUpsert(Box::new(upsert)),
                        occurred_at: msg_occurred,
                        feeder_entered_ms,
                        staged_at: Instant::now(),
                        space_lookup_ms,
                    },
                    feeder_entered_ms,
                )
                .await;
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn emit_message_delete(
        &self,
        space_id: String,
        msg_id: String,
        actor_origin: ActorOrigin,
        reason: DeleteReason,
        occurred_at: TimestampMs,
        feeder_entered_ms: i64,
        space_lookup_ms: u64,
    ) {
        let ev = InboundEvent::MessageDeleted(MessageDeletedEvent {
            target: MessageLocator::from_source(space_id, msg_id),
            deleted_at: occurred_at,
            actor: None,
            actor_origin,
            reason,
        });
        self.push_inbound_event_timed(
            ev,
            occurred_at,
            feeder_entered_ms,
            FeederStageTimings { space_lookup_ms, ..Default::default() },
        )
        .await;
    }

    async fn emit_system_notice(
        &self,
        msg: &GwMessage,
        self_id: &str,
        ext_space_id: String,
        feeder_entered_ms: i64,
        space_lookup_ms: u64,
    ) {
        let map_started = Instant::now();
        let notice = map::system_notice_from_message(msg, self_id, RemoteSpaceId::from(ext_space_id));
        let content_map_ms = map_started.elapsed().as_millis() as u64;
        self.push_inbound_event_timed(
            InboundEvent::SystemNotice(notice),
            TimestampMs::new(msg.created_ms),
            feeder_entered_ms,
            FeederStageTimings { space_lookup_ms, content_map_ms, ..Default::default() },
        )
        .await;
    }

    async fn emit_message_edit(
        &self,
        edit: PendingMessageEdit,
        ext_space_id: String,
        feeder_entered_ms: i64,
        space_lookup_ms: u64,
    ) {
        let target = MessageLocator {
            space_id: RemoteSpaceId::from(ext_space_id),
            source_id: Some(MessageSourceId::from(edit.msg_id)),
            platform_id: edit.platform_id,
        };
        let ev = InboundEvent::MessageEdited(MessageEditedEvent {
            target,
            edited_at: edit.edited_at,
            revision: None,
            editor: Some(edit.editor),
            actor_origin: edit.actor_origin,
            new_content: edit.new_content,
        });
        self.push_inbound_event_timed(
            ev,
            edit.edited_at,
            feeder_entered_ms,
            FeederStageTimings { space_lookup_ms, content_map_ms: edit.content_map_ms, ..Default::default() },
        )
        .await;
    }

    async fn emit_message_upsert(
        &self,
        upsert: PendingMessageUpsert,
        ext_space_id: String,
        deadline: Instant,
        feeder_entered_ms: i64,
        space_lookup_ms: u64,
    ) {
        let map_started = Instant::now();
        let mut created = map::message_created(
            &upsert.msg,
            &upsert.self_id,
            upsert.actor_origin,
            false,
            RemoteSpaceId::from(ext_space_id),
        );
        self.enrich_self_principal(&mut created.sender);
        let content_map_ms = upsert.content_map_ms.saturating_add(map_started.elapsed().as_millis() as u64);
        let sender_started = Instant::now();
        self.resolve_sender_name_until(
            &upsert.msg.chat,
            &mut created.sender,
            &upsert.msg.mentions,
            upsert.msg.created_ms,
            deadline,
        )
        .await;
        let sender_lookup_ms = sender_started.elapsed().as_millis() as u64;
        self.reaction_snapshots.lock().await.seed_if_absent(&upsert.msg.id);
        self.push_inbound_event_timed(
            InboundEvent::MessageCreated(created),
            TimestampMs::new(upsert.msg.created_ms),
            feeder_entered_ms,
            FeederStageTimings { space_lookup_ms, sender_lookup_ms, content_map_ms, queue_push_ms: 0 },
        )
        .await;
        self.inbound_dedup.lock().await.complete("msg", &upsert.dedup_key);
    }

    #[allow(clippy::too_many_arguments)]
    async fn emit_reaction_changed(
        &self,
        space_id: String,
        msg_id: &str,
        actor: PrincipalRef,
        actor_origin: ActorOrigin,
        emoji: EmojiRef,
        op: ReactionOp,
        occurred_at: TimestampMs,
        feeder_entered_ms: i64,
        space_lookup_ms: u64,
    ) {
        let event = InboundEvent::ReactionChanged(ReactionChangedEvent {
            target: MessageLocator::from_source(space_id, msg_id),
            actor,
            actor_origin,
            emoji,
            op,
            reaction_id: None,
        });
        self.push_inbound_event_timed(
            event,
            occurred_at,
            feeder_entered_ms,
            FeederStageTimings { space_lookup_ms, ..Default::default() },
        )
        .await;
    }

    async fn stage_pending_chat_event(
        &self,
        pending_chats: &mut PendingChatQueue,
        chat_id: &str,
        mut event: PendingChatEvent,
        feeder_entered_ms: i64,
    ) {
        let now = Instant::now();
        let fetch_inflight = self.is_chat_fetch_inflight(chat_id);
        event.kind.set_awaiting_fetch(fetch_inflight);
        let first_for_chat = !pending_chats.has_chat(chat_id);
        let retry_cooldown = stage_retry_cooldown(fetch_inflight, self.chat_map.fetch_timeout_remaining(chat_id, now));
        let evictions = pending_chats.stage(chat_id, event, now, fetch_inflight, retry_cooldown);
        if first_for_chat {
            tracing::info!(
                chat_id = %chat_id,
                fetch_inflight,
                retry_in_ms = retry_cooldown.as_millis() as u64,
                pending_chats = pending_chats.buckets.len(),
                "staged first inbound event for unresolved chat awaiting space id"
            );
        }
        self.handle_pending_evictions(evictions, feeder_entered_ms).await;
    }

    async fn handle_pending_evictions(&self, evictions: Vec<PendingEviction>, feeder_entered_ms: i64) {
        if evictions.is_empty() {
            return;
        }
        let all_keys: Vec<&str> = evictions.iter().flat_map(|ev| ev.dedup_keys.iter().map(String::as_str)).collect();
        if !all_keys.is_empty() {
            let mut dedup = self.inbound_dedup.lock().await;
            for key in all_keys {
                dedup.abort("msg", key);
            }
        }
        for ev in evictions {
            tracing::warn!(
                chat_id = %ev.chat_id,
                dropped = ev.dropped_count,
                reason = ev.reason,
                "dropped staged inbound openlark events awaiting space id resolution"
            );
            if ev.emit_gap {
                let to_ms =
                    TimestampMs::new(if ev.latest_occurred_ms > 0 { ev.latest_occurred_ms } else { feeder_entered_ms });
                let from_ms = TimestampMs::new(if ev.earliest_occurred_ms > 0 {
                    ev.earliest_occurred_ms.min(to_ms.as_i64())
                } else {
                    to_ms.as_i64().saturating_sub(DEFAULT_GAP_LOOKBACK_MS)
                });
                self.push_inbound_event_timed(
                    InboundEvent::StreamGap(StreamGapEvent {
                        reason: StreamGapReason::BufferOverflow,
                        affected_spaces: GapScope::All,
                        from_ms,
                        to_ms,
                    }),
                    to_ms,
                    feeder_entered_ms,
                    FeederStageTimings::default(),
                )
                .await;
            }
        }
    }

    async fn flush_pending_chat(
        &self,
        chat_id: &str,
        ext_space_id: &str,
        events: VecDeque<PendingChatEvent>,
    ) -> Option<Option<SpaceMetadata>> {
        // Honor each staged message's original feeder enrichment deadline so waiting on a slow
        // `chats.get` / `chats.json` persist never grants a second full realtime budget on flush,
        // while still capping any flush batch to one `realtime_enrich_budget` from flush start.
        let flush_cap = Instant::now() + self.settings.timing.realtime_enrich_budget;
        // Snapshot any newly refreshed `space_cache` entry before earlier `SpaceLeft` events clear it.
        let refreshed_entry = self.space_cache.lock().await.get(chat_id).cloned();
        let mut last_space_meta: Option<Option<SpaceMetadata>> = None;
        for ev in events {
            let space_lookup_ms = ev.space_lookup_ms.saturating_add(ev.staged_at.elapsed().as_millis() as u64);
            match ev.kind {
                PendingChatEventKind::MessageDelete { msg_id, actor_origin, reason } => {
                    self.emit_message_delete(
                        ext_space_id.to_string(),
                        msg_id,
                        actor_origin,
                        reason,
                        ev.occurred_at,
                        ev.feeder_entered_ms,
                        space_lookup_ms,
                    )
                    .await;
                }
                PendingChatEventKind::SystemNotice { msg, self_id } => {
                    self.emit_system_notice(
                        &msg,
                        &self_id,
                        ext_space_id.to_string(),
                        ev.feeder_entered_ms,
                        space_lookup_ms,
                    )
                    .await;
                }
                PendingChatEventKind::MessageEdit(edit) => {
                    self.emit_message_edit(*edit, ext_space_id.to_string(), ev.feeder_entered_ms, space_lookup_ms)
                        .await;
                }
                PendingChatEventKind::MessageUpsert(upsert) => {
                    let enrich_deadline = upsert.enrich_deadline.min(flush_cap);
                    self.emit_message_upsert(
                        *upsert,
                        ext_space_id.to_string(),
                        enrich_deadline,
                        ev.feeder_entered_ms,
                        space_lookup_ms,
                    )
                    .await;
                }
                PendingChatEventKind::Reaction { msg_id, actor, actor_origin, emoji, op } => {
                    self.emit_reaction_changed(
                        ext_space_id.to_string(),
                        &msg_id,
                        actor,
                        actor_origin,
                        emoji,
                        op,
                        ev.occurred_at,
                        ev.feeder_entered_ms,
                        space_lookup_ms,
                    )
                    .await;
                }
                PendingChatEventKind::SpaceLeft { .. } => {
                    let canonical = self.is_canonical_delete_space_id(chat_id, ext_space_id, Instant::now()).await;
                    self.space_cache.lock().await.remove(chat_id);
                    last_space_meta = Some(None);
                    if canonical {
                        self.emit_space_left(
                            chat_id,
                            ext_space_id.to_string(),
                            ev.occurred_at,
                            ev.feeder_entered_ms,
                            space_lookup_ms,
                        )
                        .await;
                    } else {
                        tracing::debug!(
                            internal_id = %chat_id,
                            "suppressed non-canonical staged SpaceUpdated::Left"
                        );
                    }
                }
                PendingChatEventKind::SpaceUpdateAvatar { chat } => {
                    if !is_canonical_chat_space_id(&chat, ext_space_id) {
                        tracing::debug!(
                            internal_id = %chat_id,
                            "suppressed non-canonical staged SpaceUpdated::AvatarChanged"
                        );
                        continue;
                    }
                    let prev = match &last_space_meta {
                        Some(m) => m.clone(),
                        None => self.canonical_cached_space_meta(chat_id).await,
                    };
                    let candidate = map::space_metadata_with_id(&chat, ext_space_id);
                    if candidate.avatar_asset_id.is_some()
                        && prev.as_ref().is_none_or(|p| p.avatar_asset_id != candidate.avatar_asset_id)
                    {
                        let next_meta = self.cache_space_meta(chat_id, &chat, ext_space_id, Instant::now()).await;
                        self.emit_space_avatar_changed(
                            chat_id,
                            next_meta.clone(),
                            ev.occurred_at,
                            ev.feeder_entered_ms,
                            space_lookup_ms,
                        )
                        .await;
                        last_space_meta = Some(Some(next_meta));
                    }
                }
                PendingChatEventKind::SpaceUpsertInline { chat, prev_meta, .. } => {
                    if !is_canonical_chat_space_id(&chat, ext_space_id) {
                        tracing::debug!(
                            internal_id = %chat_id,
                            "suppressed non-canonical staged inline SpaceUpdated"
                        );
                        continue;
                    }
                    let effective_prev = match &last_space_meta {
                        Some(m) => m.as_ref(),
                        None => prev_meta.as_ref(),
                    };
                    let next_meta = self.cache_space_meta(chat_id, &chat, ext_space_id, Instant::now()).await;
                    self.emit_space_upsert_if_changed(
                        chat_id,
                        effective_prev,
                        next_meta.clone(),
                        ev.occurred_at,
                        ev.feeder_entered_ms,
                        space_lookup_ms,
                    )
                    .await;
                    last_space_meta = Some(Some(next_meta));
                }
                PendingChatEventKind::SpaceUpsertRefresh { prev_meta, .. } => {
                    if let Some(entry) = refreshed_entry.as_ref() {
                        if !is_canonical_space_meta(&entry.meta) {
                            tracing::debug!(
                                internal_id = %chat_id,
                                "suppressed non-canonical staged refresh SpaceUpdated"
                            );
                            continue;
                        }
                        if last_space_meta == Some(None) {
                            self.space_cache.lock().await.insert(chat_id.to_string(), entry.clone());
                        }
                        let effective_prev = match &last_space_meta {
                            Some(m) => m.as_ref(),
                            None => prev_meta.as_ref(),
                        };
                        self.emit_space_upsert_if_changed(
                            chat_id,
                            effective_prev,
                            entry.meta.clone(),
                            ev.occurred_at,
                            ev.feeder_entered_ms,
                            space_lookup_ms,
                        )
                        .await;
                        last_space_meta = Some(Some(entry.meta.clone()));
                    }
                }
            }
        }
        last_space_meta
    }

    async fn flush_and_maintain_pending_chats(&self, pending_chats: &mut PendingChatQueue) {
        let now = Instant::now();
        for chat_id in pending_chats.chat_ids() {
            if self.is_pending_space_refresh_ready(pending_chats, &chat_id).await
                && let Some(ext) = self.lookup_cached_external_space_id(&chat_id, now).await
                && let Some(events) = pending_chats.take_chat(&chat_id)
            {
                let _ = self.flush_pending_chat(&chat_id, &ext, events).await;
            }
        }
        let evictions = pending_chats.expire(now);
        let entered_ms = TimestampMs::now_utc().as_i64();
        self.handle_pending_evictions(evictions, entered_ms).await;

        let retry_now = Instant::now();
        let mut ready_after_drop: Vec<String> = Vec::new();
        for chat_id in pending_chats.chat_ids() {
            let inflight = self.is_chat_fetch_inflight(&chat_id);
            let mut non_timeout_finished = false;
            {
                let Some(bucket) = pending_chats.buckets.get_mut(&chat_id) else {
                    continue;
                };
                if inflight {
                    bucket.fetch_was_inflight = true;
                } else if bucket.fetch_was_inflight {
                    bucket.fetch_was_inflight = false;
                    let timeout_remaining = self.chat_map.fetch_timeout_remaining(&chat_id, retry_now);
                    bucket.next_retry_at = retry_now + post_inflight_retry_cooldown(timeout_remaining);
                    non_timeout_finished = timeout_remaining.is_none();
                } else if retry_now >= bucket.next_retry_at {
                    if self.maybe_spawn_bg_chat_fetch(&chat_id, retry_now) {
                        bucket.fetch_was_inflight = true;
                        pending_chats.mark_chat_events_awaiting_fetch(&chat_id);
                    } else {
                        bucket.next_retry_at = retry_now + PENDING_CHAT_RETRY_TICK;
                    }
                }
            }
            if non_timeout_finished {
                let current_ver = self.space_cache_version(&chat_id).await;
                let has_cached_ext = self.lookup_cached_external_space_id(&chat_id, retry_now).await.is_some();
                let dropped = pending_chats.drop_failed_chat_events(&chat_id, current_ver, has_cached_ext, retry_now);
                if dropped > 0 {
                    tracing::debug!(
                        chat_id = %chat_id,
                        dropped,
                        "dropped staged chat change events after non-timeout chats.get failure"
                    );
                }
                ready_after_drop.push(chat_id);
            }
        }
        for chat_id in ready_after_drop {
            if self.is_pending_space_refresh_ready(pending_chats, &chat_id).await
                && let Some(ext) = self.lookup_cached_external_space_id(&chat_id, retry_now).await
                && let Some(events) = pending_chats.take_chat(&chat_id)
            {
                let _ = self.flush_pending_chat(&chat_id, &ext, events).await;
            }
        }
        maybe_warn_stuck_pending_chats(pending_chats, retry_now);
    }

    async fn record_recent_plugin_reaction(&self, msg_id: &str, lark_emoji: &str, is_add: bool) {
        let now = Instant::now();
        let mut recent = self.recent_plugin_reactions.lock().await;
        while let Some(front) = recent.front() {
            if now.duration_since(front.recorded_at) > PLUGIN_REACTION_ECHO_TTL {
                recent.pop_front();
            } else {
                break;
            }
        }
        while recent.len() >= RECENT_PLUGIN_REACTIONS_MAX {
            recent.pop_front();
        }
        recent.push_back(RecentPluginReaction {
            msg_id: msg_id.to_string(),
            lark_emoji: lark_emoji.to_string(),
            is_add,
            recorded_at: now,
        });
    }

    async fn consume_recent_plugin_reaction(&self, msg_id: &str, lark_emoji: &str, is_add: bool) -> bool {
        let now = Instant::now();
        let mut recent = self.recent_plugin_reactions.lock().await;
        recent.retain(|entry| now.duration_since(entry.recorded_at) <= PLUGIN_REACTION_ECHO_TTL);
        if let Some(pos) = recent.iter().position(|entry| {
            entry.msg_id == msg_id && entry.lark_emoji.eq_ignore_ascii_case(lark_emoji) && entry.is_add == is_add
        }) {
            recent.remove(pos);
            true
        } else {
            false
        }
    }

    fn self_gw_user(st: &LinkState) -> Option<GwUser> {
        st.identity.as_ref().map(|i| i.user.clone())
    }

    async fn record_reaction_actor_names(&self, counts: &[GwReactionCount]) {
        let mut book = self.name_book.lock().await;
        for rc in counts {
            for actor in &rc.actors {
                let uid = actor.user.id.trim();
                if !uid.is_empty()
                    && let Some(name) = map::display(&actor.user)
                {
                    book.record(uid, &name, NameResolutionSource::MessageInline);
                }
            }
        }
    }

    fn build_reaction_snapshot(
        counts: &[GwReactionCount],
        self_user: Option<&GwUser>,
        self_id: &str,
    ) -> MessageReactionSnapshot {
        let mut snap = MessageReactionSnapshot::new();
        for rc in counts {
            let emoji = rc.emoji.trim();
            if emoji.is_empty() {
                continue;
            }
            if rc.count == 0 && rc.mine != Some(true) {
                continue;
            }
            let mut users: BTreeMap<String, CachedReactionUser> = BTreeMap::new();
            for actor in &rc.actors {
                let uid = actor.user.id.trim();
                if uid.is_empty() {
                    continue;
                }
                let is_mine = actor.mine || (!self_id.is_empty() && uid == self_id);
                users.insert(
                    uid.to_string(),
                    CachedReactionUser {
                        user: Some(actor.user.clone()),
                        at_ms: actor.at_ms.or(rc.updated_ms),
                        is_mine,
                    },
                );
            }
            for raw_uid in &rc.users {
                let uid = raw_uid.trim();
                if uid.is_empty() {
                    continue;
                }
                users.entry(uid.to_string()).or_insert_with(|| {
                    let is_mine = !self_id.is_empty() && uid == self_id;
                    CachedReactionUser {
                        user: is_mine.then(|| self_user.cloned()).flatten(),
                        at_ms: rc.updated_ms,
                        is_mine,
                    }
                });
            }
            match rc.mine {
                Some(false) if !self_id.is_empty() => {
                    users.remove(self_id);
                }
                Some(true) if !self_id.is_empty() => {
                    users.entry(self_id.to_string()).or_insert_with(|| CachedReactionUser {
                        user: self_user.cloned(),
                        at_ms: rc.updated_ms,
                        is_mine: true,
                    });
                }
                _ => {}
            }
            if !users.is_empty() {
                snap.insert(emoji.to_string(), users);
            }
        }
        snap
    }

    fn map_reaction_summaries(counts: &[GwReactionCount], self_id: &str) -> Vec<MessageReactionSummary> {
        let mut out = Vec::new();
        for rc in counts {
            let emoji_raw = rc.emoji.trim();
            if emoji_raw.is_empty() {
                continue;
            }
            let mut reactors: Vec<PrincipalId> = Vec::new();
            let mut seen: HashSet<String> = HashSet::new();
            for actor in &rc.actors {
                let uid = actor.user.id.trim();
                if is_valid_opaque_id(uid) && seen.insert(uid.to_string()) {
                    reactors.push(PrincipalId::from(uid));
                }
            }
            for raw_uid in &rc.users {
                let uid = raw_uid.trim();
                if is_valid_opaque_id(uid) && seen.insert(uid.to_string()) {
                    reactors.push(PrincipalId::from(uid));
                }
            }
            match rc.mine {
                Some(true) if !self_id.is_empty() && is_valid_opaque_id(self_id) => {
                    if seen.insert(self_id.to_string()) {
                        reactors.push(PrincipalId::from(self_id));
                    }
                }
                Some(false) if !self_id.is_empty() => {
                    reactors.retain(|p| p.as_str() != self_id);
                }
                _ => {}
            }
            let includes_self = rc.mine.unwrap_or_else(|| {
                !self_id.is_empty()
                    && (rc.actors.iter().any(|a| a.mine || a.user.id.trim() == self_id)
                        || rc.users.iter().any(|u| u.trim() == self_id))
            });
            let count = rc.count.max(reactors.len() as u32);
            if count == 0 {
                continue;
            }
            out.push(MessageReactionSummary {
                emoji: emoji::lark_key_to_emoji_ref(emoji_raw),
                count,
                reactors,
                includes_self,
            });
        }
        out
    }

    async fn principal_ref_for_cached_reactor(
        &self,
        uid: &str,
        entry: &CachedReactionUser,
        self_user: Option<&GwUser>,
    ) -> PrincipalRef {
        let mut principal = if let Some(u) = entry.user.as_ref() {
            map::principal_ref(u, None)
        } else if entry.is_mine
            && let Some(su) = self_user
        {
            map::principal_ref(su, None)
        } else {
            let id = if is_valid_opaque_id(uid) { PrincipalId::from(uid) } else { PrincipalId::from("unknown") };
            PrincipalRef {
                id,
                kind: PrincipalKind::Human,
                display_name: None,
                name_source: Some(NameResolutionSource::Unresolved),
                avatar_url: None,
                avatar_asset_id: None,
                is_external: false,
                cross_app_keys: Vec::new(),
            }
        };
        if let Some(su) = self_user {
            map::enrich_self_principal_keys(&mut principal, &map::principal_ref(su, None));
        } else {
            self.enrich_self_principal(&mut principal);
        }
        if principal.display_name.is_none()
            && is_valid_opaque_id(uid)
            && let Some(name) = self.name_book.lock().await.lookup(uid)
        {
            principal.display_name = Some(name);
            principal.name_source = Some(NameResolutionSource::CachedRoster);
        }
        principal
    }

    async fn fetch_reactions_batched(&self, msg_ids: &[String]) -> HashMap<String, Vec<GwReactionCount>> {
        let st = self.link.state();
        if !st.has_feature("im.v1") || !st.has_scope("messages.read") {
            return HashMap::new();
        }
        let mut unique_ids = Vec::new();
        let mut seen = HashSet::new();
        for id in msg_ids {
            let trimmed = id.trim();
            if is_decimal_id(trimmed) && seen.insert(trimmed.to_string()) {
                unique_ids.push(trimmed.to_string());
            }
        }
        if unique_ids.is_empty() {
            return HashMap::new();
        }
        let self_id = st.identity.as_ref().map(|i| i.user.id.as_str()).unwrap_or_default();
        let self_user = Self::self_gw_user(&st);
        let budget = self.reaction_hydrate_timeout();
        let deadline = tokio::time::Instant::now() + budget;
        let mut out: HashMap<String, Vec<GwReactionCount>> = HashMap::new();
        for chunk in unique_ids.chunks(GATEWAY_REACTIONS_LIST_MAX) {
            let Some(remaining) = deadline.checked_duration_since(tokio::time::Instant::now()) else {
                self.reaction_worker_state.lock().unwrap_or_else(|e| e.into_inner()).metrics.hydrate_sub_timeouts += 1;
                tracing::debug!(
                    timeout_ms = budget.as_millis() as u64,
                    "best-effort reactions.list budget exhausted during history/get hydration"
                );
                break;
            };
            if remaining.is_zero() {
                self.reaction_worker_state.lock().unwrap_or_else(|e| e.into_inner()).metrics.hydrate_sub_timeouts += 1;
                tracing::debug!(
                    timeout_ms = budget.as_millis() as u64,
                    "best-effort reactions.list budget exhausted during history/get hydration"
                );
                break;
            }
            match tokio::time::timeout(
                remaining,
                self.link.call::<GwReactionsPage>("reactions.list", json!({ "messages": chunk })),
            )
            .await
            {
                Ok(Ok(page)) => {
                    let returned = page.items.len();
                    let mut by_msg: HashMap<String, Vec<GwReactionCount>> = HashMap::new();
                    for item in page.items {
                        self.record_reaction_actor_names(&item.reactions).await;
                        by_msg.entry(item.message).or_default().extend(item.reactions);
                    }
                    {
                        let mut cache = self.reaction_snapshots.lock().await;
                        for id in chunk {
                            let counts = by_msg.get(id).map(Vec::as_slice).unwrap_or(&[]);
                            let snap = Self::build_reaction_snapshot(counts, self_user.as_ref(), self_id);
                            cache.put(id.clone(), snap);
                        }
                    }
                    tracing::debug!(queried = chunk.len(), returned, "hydrated message reactions via reactions.list");
                    out.extend(by_msg);
                }
                Ok(Err(e)) => {
                    tracing::debug!(
                        error = %e,
                        queried = chunk.len(),
                        "best-effort reactions.list failed during history/get hydration"
                    );
                }
                Err(_) => {
                    self.reaction_worker_state
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .metrics
                        .hydrate_sub_timeouts += 1;
                    tracing::debug!(
                        timeout_ms = budget.as_millis() as u64,
                        queried = chunk.len(),
                        "best-effort reactions.list timed out during history/get hydration"
                    );
                    break;
                }
            }
        }
        out
    }

    async fn hydrate_message_reactions(&self, events: &mut [MessageCreatedEvent], self_id: &str) {
        let msg_ids: Vec<String> =
            events.iter().filter_map(|e| e.locator.source_id.as_ref().map(|s| s.as_str().to_string())).collect();
        if msg_ids.is_empty() {
            return;
        }
        let reactions_by_msg = self.fetch_reactions_batched(&msg_ids).await;
        if reactions_by_msg.is_empty() {
            return;
        }
        for ev in events {
            let Some(msg_id) = ev.locator.source_id.as_ref().map(|s| s.as_str()) else { continue };
            if let Some(counts) = reactions_by_msg.get(msg_id) {
                ev.reactions = Self::map_reaction_summaries(counts, self_id);
            }
        }
    }

    async fn run_reaction_worker(
        self: Arc<Self>,
        mut flush_rx: mpsc::Receiver<tokio::sync::oneshot::Sender<()>>,
        mut stop: watch::Receiver<bool>,
    ) {
        let mut link_watch = self.link.watch();
        let mut flush_waiters: Vec<tokio::sync::oneshot::Sender<()>> = Vec::new();

        'worker: loop {
            if *stop.borrow() {
                break;
            }
            while let Ok(tx) = flush_rx.try_recv() {
                flush_waiters.push(tx);
            }

            let st = self.link.state();
            let link_online = st.status == LinkStatus::Up && st.session == Session::Ok;
            if !link_online {
                for tx in flush_waiters.drain(..) {
                    let _ = tx.send(());
                }
                tokio::select! {
                    biased;
                    () = wait_for_stop(&mut stop) => break 'worker,
                    changed = link_watch.changed() => {
                        if changed.is_err() {
                            break 'worker;
                        }
                    }
                    _ = self.reaction_worker_notify.notified() => {}
                    maybe_flush = flush_rx.recv() => {
                        if let Some(tx) = maybe_flush {
                            let _ = tx.send(());
                        } else {
                            break 'worker;
                        }
                    }
                }
                continue;
            }

            let self_id = st.identity.as_ref().map(|i| i.user.id.as_str()).unwrap_or_default().to_string();
            let self_user = Self::self_gw_user(&st);
            let can_fallback = st.has_feature("im.v1") && st.has_scope("messages.read");
            let now = self.reaction_clock.now();
            let window = self.settings.timing.fallback_reaction_window;
            let pick = {
                let mut state = self.reaction_worker_state.lock().unwrap_or_else(|e| e.into_inner());
                state.pick_next_step(now, window, can_fallback)
            };

            match pick {
                WorkerPick::StructuredBatch(items) => {
                    for (msg_id, chat, deltas) in items {
                        for delta in deltas {
                            tokio::select! {
                                biased;
                                () = wait_for_stop(&mut stop) => break 'worker,
                                () = self.ingest_structured_reaction(
                                    &chat,
                                    &msg_id,
                                    delta.rx,
                                    delta.ch_mine,
                                    &self_id,
                                    delta.occurred_at,
                                    TimestampMs::now_utc().as_i64(),
                                    None,
                                ) => {}
                            }
                        }
                        let mut state = self.reaction_worker_state.lock().unwrap_or_else(|e| e.into_inner());
                        state.in_flight_msgs.remove(&msg_id);
                        state.cleanup_empty_entry(&msg_id);
                    }
                }
                WorkerPick::ResolveChat(msg_id) => {
                    let timeout = self.reaction_hydrate_timeout();
                    let rpc_deadline = self.reaction_clock.now() + timeout;
                    let res = tokio::select! {
                        biased;
                        () = wait_for_stop(&mut stop) => break 'worker,
                        r = self.link.call::<GwMessage>("messages.get", json!({ "message": &msg_id })) => Ok(r),
                        () = self.reaction_clock.sleep_until(rpc_deadline) => Err(()),
                    };
                    let timed_out = res.is_err();
                    let cooldown = self.settings.timing.fallback_reaction_cooldown;
                    let mut state = self.reaction_worker_state.lock().unwrap_or_else(|e| e.into_inner());
                    state.in_flight_msgs.remove(&msg_id);
                    match res {
                        Ok(Ok(m)) if is_valid_opaque_id(&m.chat) => {
                            tracing::debug!(
                                message_id = %msg_id,
                                chat = %m.chat,
                                "recovered missing reaction chat via background messages.get"
                            );
                            state.record_msg_chat(&msg_id, &m.chat);
                            state.cleanup_empty_entry(&msg_id);
                        }
                        _ => {
                            if timed_out {
                                state.metrics.chat_resolve_timeouts += 1;
                            }
                            let next_cooldown = self.reaction_clock.now() + cooldown;
                            state.chat_cooldown_until = Some(next_cooldown);
                            if let Some(entry) = state.entries.get_mut(&msg_id)
                                && entry.chat.is_none()
                            {
                                entry.chat_attempts += 1;
                                if entry.chat_attempts >= FALLBACK_REACTION_MAX_ATTEMPTS {
                                    let attempts = entry.chat_attempts;
                                    state.entries.remove(&msg_id);
                                    state.order.retain(|id| id != &msg_id);
                                    state.metrics.dropped_retry_exhausted += 1;
                                    state.arm_gap(None, TimestampMs::now_utc());
                                    tracing::warn!(
                                        message_id = %msg_id,
                                        attempts,
                                        "dropping reaction change after exhausted messages.get retries"
                                    );
                                } else {
                                    entry.next_retry_at = Some(next_cooldown);
                                    let attempt = entry.chat_attempts;
                                    state.metrics.chat_resolve_retries += 1;
                                    tracing::debug!(
                                        message_id = %msg_id,
                                        attempt,
                                        cooldown_ms = cooldown.as_millis() as u64,
                                        "deferring chatless reaction for retry after messages.get failure/timeout"
                                    );
                                }
                            } else {
                                state.cleanup_empty_entry(&msg_id);
                            }
                        }
                    }
                }
                WorkerPick::FetchFallbackBatch(items) => {
                    let msg_ids: Vec<&str> = items.iter().map(|(id, _, _)| id.as_str()).collect();
                    let timeout = self.reaction_hydrate_timeout();
                    let rpc_deadline = self.reaction_clock.now() + timeout;
                    let res = tokio::select! {
                        biased;
                        () = wait_for_stop(&mut stop) => break 'worker,
                        r = self.link.call::<GwReactionsPage>("reactions.list", json!({ "messages": msg_ids })) => Ok(r),
                        () = self.reaction_clock.sleep_until(rpc_deadline) => Err(()),
                    };
                    match res {
                        Ok(Ok(page)) => {
                            let mut by_msg: HashMap<String, Vec<GwReactionCount>> = HashMap::new();
                            for item in page.items {
                                tokio::select! {
                                    biased;
                                    () = wait_for_stop(&mut stop) => break 'worker,
                                    () = self.record_reaction_actor_names(&item.reactions) => {}
                                }
                                by_msg.entry(item.message).or_default().extend(item.reactions);
                            }
                            for (msg_id, internal_chat, occurred_at) in &items {
                                let counts = by_msg.remove(msg_id).unwrap_or_default();
                                tokio::select! {
                                    biased;
                                    () = wait_for_stop(&mut stop) => break 'worker,
                                    () = self.apply_fallback_reaction_snapshot(
                                        internal_chat,
                                        msg_id,
                                        &counts,
                                        self_user.as_ref(),
                                        &self_id,
                                        *occurred_at,
                                    ) => {}
                                }
                            }
                            let mut state = self.reaction_worker_state.lock().unwrap_or_else(|e| e.into_inner());
                            for (msg_id, _, _) in items {
                                state.in_flight_msgs.remove(&msg_id);
                                if let Some(entry) = state.entries.get_mut(&msg_id) {
                                    entry.folded_from_structured = false;
                                }
                                state.cleanup_empty_entry(&msg_id);
                            }
                        }
                        Ok(Err(e)) => {
                            let cooldown = self.settings.timing.fallback_reaction_cooldown;
                            let next_cooldown = self.reaction_clock.now() + cooldown;
                            let mut state = self.reaction_worker_state.lock().unwrap_or_else(|e| e.into_inner());
                            state.list_cooldown_until = Some(next_cooldown);
                            tracing::debug!(
                                queried = items.len(),
                                error = %e,
                                cooldown_ms = cooldown.as_millis() as u64,
                                "fallback reactions.list failed in worker; scheduling retry after cooldown"
                            );
                            for (msg_id, internal_chat, occurred_at) in items {
                                state.in_flight_msgs.remove(&msg_id);
                                Self::requeue_or_drop_fallback_on_failure(
                                    &mut state,
                                    &msg_id,
                                    internal_chat,
                                    occurred_at,
                                    next_cooldown,
                                );
                            }
                        }
                        Err(_) => {
                            let cooldown = self.settings.timing.fallback_reaction_cooldown;
                            let next_cooldown = self.reaction_clock.now() + cooldown;
                            let mut state = self.reaction_worker_state.lock().unwrap_or_else(|e| e.into_inner());
                            state.list_cooldown_until = Some(next_cooldown);
                            state.metrics.list_rpc_timeouts += 1;
                            tracing::debug!(
                                queried = items.len(),
                                timeout_ms = timeout.as_millis() as u64,
                                cooldown_ms = cooldown.as_millis() as u64,
                                "fallback reactions.list timed out in worker; scheduling retry after cooldown"
                            );
                            for (msg_id, internal_chat, occurred_at) in items {
                                state.in_flight_msgs.remove(&msg_id);
                                Self::requeue_or_drop_fallback_on_failure(
                                    &mut state,
                                    &msg_id,
                                    internal_chat,
                                    occurred_at,
                                    next_cooldown,
                                );
                            }
                        }
                    }
                }
                WorkerPick::Idle { next_wake, in_flight_empty, pending_gap } => {
                    if let Some((gap_all, chats, gap_ts)) = pending_gap {
                        let affected_spaces = if gap_all {
                            GapScope::All
                        } else {
                            let mut spaces = Vec::with_capacity(chats.len());
                            for cid in chats {
                                let ext = if is_valid_opaque_id(&cid) {
                                    tokio::select! {
                                        biased;
                                        () = wait_for_stop(&mut stop) => break 'worker,
                                        resolved = self.resolve_external_space_id(&cid) => resolved,
                                    }
                                } else {
                                    cid
                                };
                                spaces.push(RemoteSpaceId::from(ext));
                            }
                            GapScope::List { spaces }
                        };
                        let from_ms = TimestampMs::new(gap_ts.as_i64().saturating_sub(DEFAULT_GAP_LOOKBACK_MS));
                        tokio::select! {
                            biased;
                            () = wait_for_stop(&mut stop) => break 'worker,
                            () = self.push_inbound_event(
                                InboundEvent::StreamGap(StreamGapEvent {
                                    reason: StreamGapReason::BufferOverflow,
                                    affected_spaces,
                                    from_ms,
                                    to_ms: gap_ts,
                                }),
                                gap_ts,
                            ) => {}
                        }
                    }
                    if in_flight_empty {
                        while let Ok(tx) = flush_rx.try_recv() {
                            flush_waiters.push(tx);
                        }
                        for tx in flush_waiters.drain(..) {
                            let _ = tx.send(());
                        }
                    }
                    let clock = self.reaction_clock.clone();
                    let sleep_fut = async move {
                        if let Some(deadline) = next_wake {
                            clock.sleep_until(deadline).await;
                        } else {
                            std::future::pending::<()>().await;
                        }
                    };
                    tokio::select! {
                        biased;
                        () = wait_for_stop(&mut stop) => break 'worker,
                        _ = sleep_fut => {}
                        _ = self.reaction_worker_notify.notified() => {}
                        changed = link_watch.changed() => {
                            if changed.is_err() {
                                break 'worker;
                            }
                        }
                        maybe_flush = flush_rx.recv() => {
                            if let Some(tx) = maybe_flush {
                                flush_waiters.push(tx);
                            } else {
                                break 'worker;
                            }
                        }
                    }
                }
            }
        }
    }

    fn requeue_or_drop_fallback_on_failure(
        state: &mut ReactionWorkerState,
        msg_id: &str,
        internal_chat: String,
        occurred_at: TimestampMs,
        next_cooldown: Instant,
    ) {
        let Some(entry) = state.entries.get_mut(msg_id) else { return };
        entry.list_attempts += 1;
        if !entry.needs_fallback && entry.list_attempts >= FALLBACK_REACTION_MAX_ATTEMPTS {
            let attempts = entry.list_attempts;
            if entry.structured.is_empty() {
                state.entries.remove(msg_id);
                state.order.retain(|id| id != msg_id);
            }
            state.metrics.dropped_retry_exhausted += 1;
            state.arm_gap(Some(internal_chat), occurred_at);
            tracing::warn!(
                message_id = %msg_id,
                attempts,
                "dropping fallback reaction after exhausted reactions.list retries"
            );
        } else {
            entry.needs_fallback = true;
            entry.fallback_occurred_at =
                Some(entry.fallback_occurred_at.map_or(occurred_at, |prev| prev.max(occurred_at)));
            entry.next_retry_at = max_opt_instant(entry.next_retry_at, Some(next_cooldown));
            state.metrics.list_rpc_retries += 1;
        }
    }

    async fn apply_fallback_reaction_snapshot(
        &self,
        internal_chat: &str,
        msg_id: &str,
        counts: &[GwReactionCount],
        self_user: Option<&GwUser>,
        self_id: &str,
        occurred_at: TimestampMs,
    ) {
        let next_snap = Self::build_reaction_snapshot(counts, self_user, self_id);
        let (was_cached, prev_snap) = {
            let cache = self.reaction_snapshots.lock().await;
            match cache.get(msg_id) {
                Some(prev) => (true, prev.clone()),
                None => (false, MessageReactionSnapshot::new()),
            }
        };

        let mut pending_events: Vec<(InboundEvent, TimestampMs)> = Vec::new();
        let space_id = self.resolve_external_space_id(internal_chat).await;

        for (emoji_raw, next_users) in &next_snap {
            let prev_users = prev_snap.get(emoji_raw);
            for (uid, next_entry) in next_users {
                if prev_users.is_some_and(|m| m.contains_key(uid)) {
                    continue;
                }
                let actor = self.principal_ref_for_cached_reactor(uid, next_entry, self_user).await;
                let actor_origin =
                    if next_entry.is_mine && self.consume_recent_plugin_reaction(msg_id, emoji_raw, true).await {
                        ActorOrigin::SelfViaPlugin { idempotency_key: None }
                    } else if next_entry.is_mine {
                        // On cold fallback diff without prior baseline, use `Unknown` so we never overwrite an
                        // existing plugin/auto record in Hub while still qualifying as owner-handled when unmatched.
                        if was_cached { ActorOrigin::SelfManual } else { ActorOrigin::Unknown }
                    } else {
                        ActorOrigin::Peer
                    };
                let ts = next_entry.at_ms.map(TimestampMs::new).unwrap_or(occurred_at);
                pending_events.push((
                    InboundEvent::ReactionChanged(ReactionChangedEvent {
                        target: MessageLocator::from_source(space_id.clone(), msg_id),
                        actor,
                        actor_origin,
                        emoji: emoji::lark_key_to_emoji_ref(emoji_raw),
                        op: ReactionOp::Add,
                        reaction_id: None,
                    }),
                    ts,
                ));
            }
        }

        let mut removed_count = 0usize;
        if was_cached {
            for (emoji_raw, prev_users) in &prev_snap {
                let next_users = next_snap.get(emoji_raw);
                for (uid, prev_entry) in prev_users {
                    if next_users.is_some_and(|m| m.contains_key(uid)) {
                        continue;
                    }
                    let actor = self.principal_ref_for_cached_reactor(uid, prev_entry, self_user).await;
                    let actor_origin =
                        if prev_entry.is_mine && self.consume_recent_plugin_reaction(msg_id, emoji_raw, false).await {
                            ActorOrigin::SelfViaPlugin { idempotency_key: None }
                        } else if prev_entry.is_mine {
                            ActorOrigin::SelfManual
                        } else {
                            ActorOrigin::Peer
                        };
                    removed_count += 1;
                    pending_events.push((
                        InboundEvent::ReactionChanged(ReactionChangedEvent {
                            target: MessageLocator::from_source(space_id.clone(), msg_id),
                            actor,
                            actor_origin,
                            emoji: emoji::lark_key_to_emoji_ref(emoji_raw),
                            op: ReactionOp::Remove,
                            reaction_id: None,
                        }),
                        occurred_at,
                    ));
                }
            }
        }

        let added_count = pending_events.len().saturating_sub(removed_count);
        self.reaction_snapshots.lock().await.put(msg_id.to_string(), next_snap);
        tracing::debug!(
            message_id = %msg_id,
            was_cached,
            added_count,
            removed_count,
            "diffed fallback reaction update via reactions.list"
        );
        for (ev, ts) in pending_events {
            self.push_inbound_event(ev, ts).await;
        }
    }

    async fn is_known_direct_space(&self, internal_id: &str, now: Instant) -> bool {
        self.chat_map.is_direct_chat_cached(internal_id, now)
            || self
                .space_cache
                .lock()
                .await
                .get(internal_id)
                .is_some_and(|entry| now < entry.expires_at && entry.meta.kind == SpaceKind::Direct)
    }

    async fn is_canonical_delete_space_id(&self, internal_id: &str, ext_id: &str, now: Instant) -> bool {
        map::is_open_chat_id(ext_id) || self.is_known_direct_space(internal_id, now).await
    }

    async fn space_cache_version(&self, internal_id: &str) -> u64 {
        self.space_cache.lock().await.get(internal_id).map_or(0, |entry| entry.version)
    }

    async fn canonical_cached_space_meta(&self, internal_id: &str) -> Option<SpaceMetadata> {
        self.space_cache
            .lock()
            .await
            .get(internal_id)
            .map(|entry| &entry.meta)
            .filter(|meta| is_canonical_space_meta(meta))
            .cloned()
    }

    async fn is_pending_space_refresh_ready(&self, pending_chats: &PendingChatQueue, internal_id: &str) -> bool {
        let Some(observed) = pending_chats.pending_space_refresh_version(internal_id) else {
            return true;
        };
        self.space_cache_version(internal_id).await > observed
    }

    async fn resolve_realtime_space_id_for_queue(
        &self,
        internal_id: &str,
        deadline: Instant,
        pending_chats: &PendingChatQueue,
    ) -> RealtimeSpaceResolution {
        if !self.is_pending_space_refresh_ready(pending_chats, internal_id).await {
            return RealtimeSpaceResolution::Pending;
        }
        self.resolve_realtime_space_id(internal_id, deadline, pending_chats.has_chat(internal_id)).await
    }

    async fn emit_space_left(
        &self,
        internal_id: &str,
        ext_id: String,
        occurred_at: TimestampMs,
        feeder_entered_ms: i64,
        space_lookup_ms: u64,
    ) {
        tracing::debug!(internal_id = %internal_id, space_id = %ext_id, op = "delete", "emitted SpaceUpdated::Left");
        self.push_inbound_event_timed(
            InboundEvent::SpaceUpdated(SpaceUpdatedEvent {
                space_id: RemoteSpaceId::from(ext_id),
                change: SpaceChangeKind::Left,
                metadata: None,
            }),
            occurred_at,
            feeder_entered_ms,
            FeederStageTimings { space_lookup_ms, ..Default::default() },
        )
        .await;
    }

    async fn emit_space_avatar_changed(
        &self,
        internal_id: &str,
        next_meta: SpaceMetadata,
        occurred_at: TimestampMs,
        feeder_entered_ms: i64,
        space_lookup_ms: u64,
    ) {
        tracing::debug!(
            internal_id = %internal_id,
            space_id = %next_meta.space_id,
            op = "update",
            "emitted SpaceUpdated::AvatarChanged from hydrated chat update"
        );
        self.push_inbound_event_timed(
            InboundEvent::SpaceUpdated(SpaceUpdatedEvent {
                space_id: next_meta.space_id.clone(),
                change: SpaceChangeKind::AvatarChanged,
                metadata: Some(next_meta),
            }),
            occurred_at,
            feeder_entered_ms,
            FeederStageTimings { space_lookup_ms, ..Default::default() },
        )
        .await;
    }

    async fn emit_space_upsert_if_changed(
        &self,
        internal_id: &str,
        prev_meta: Option<&SpaceMetadata>,
        next_meta: SpaceMetadata,
        occurred_at: TimestampMs,
        feeder_entered_ms: i64,
        space_lookup_ms: u64,
    ) {
        if !is_canonical_space_meta(&next_meta) {
            tracing::debug!(internal_id = %internal_id, op = "upsert", "suppressed non-canonical SpaceUpdated");
            return;
        }
        if prev_meta == Some(&next_meta) {
            return;
        }
        let change = classify_space_change(prev_meta, &next_meta);
        tracing::debug!(
            internal_id = %internal_id,
            space_id = %next_meta.space_id,
            op = "upsert",
            ?change,
            "emitted SpaceUpdated from chat upsert"
        );
        self.push_inbound_event_timed(
            InboundEvent::SpaceUpdated(SpaceUpdatedEvent {
                space_id: next_meta.space_id.clone(),
                change,
                metadata: Some(next_meta),
            }),
            occurred_at,
            feeder_entered_ms,
            FeederStageTimings { space_lookup_ms, ..Default::default() },
        )
        .await;
    }

    async fn ingest_chat_change(
        &self,
        ch: Change,
        occurred_at: TimestampMs,
        batch_entered_ms: i64,
        pending_chats: &mut PendingChatQueue,
    ) {
        let Some(internal_id) = ch
            .chat
            .as_ref()
            .map(|c| c.id().to_string())
            .or(ch.object_id)
            .map(|s| s.trim().to_string())
            .filter(|s| is_valid_opaque_id(s))
        else {
            return;
        };
        let op = ch.op.as_deref().unwrap_or("upsert").trim();
        let now = Instant::now();
        let deadline = now + self.settings.timing.realtime_enrich_budget;

        match op {
            "delete" => {
                if let Some(ChatRef::Chat(ref chat)) = ch.chat
                    && (map::is_direct_chat(chat) || map::shared_open_chat_id(chat).is_some())
                {
                    let (_, changed) = self.chat_map.record_chat(chat, now);
                    if changed {
                        self.chat_map.persist().await;
                    }
                }
                let space_started = Instant::now();
                let resolution = self.resolve_realtime_space_id_for_queue(&internal_id, deadline, pending_chats).await;
                let space_lookup_ms = space_started.elapsed().as_millis() as u64;
                match resolution {
                    RealtimeSpaceResolution::Ready(ext_id) => {
                        if let Some(queued) = pending_chats.take_chat(&internal_id) {
                            let _ = self.flush_pending_chat(&internal_id, &ext_id, queued).await;
                        }
                        let canonical = self.is_canonical_delete_space_id(&internal_id, &ext_id, Instant::now()).await;
                        self.space_cache.lock().await.remove(&internal_id);
                        if canonical {
                            self.emit_space_left(&internal_id, ext_id, occurred_at, batch_entered_ms, space_lookup_ms)
                                .await;
                        } else {
                            tracing::debug!(
                                internal_id = %internal_id,
                                op,
                                "suppressed non-canonical SpaceUpdated::Left"
                            );
                        }
                    }
                    RealtimeSpaceResolution::Pending => {
                        self.stage_pending_chat_event(
                            pending_chats,
                            &internal_id,
                            PendingChatEvent {
                                kind: PendingChatEventKind::SpaceLeft { awaiting_fetch: false },
                                occurred_at,
                                feeder_entered_ms: batch_entered_ms,
                                staged_at: Instant::now(),
                                space_lookup_ms,
                            },
                            batch_entered_ms,
                        )
                        .await;
                    }
                }
            }
            "update" => {
                // Gateway emits `"chat"` `op: "update"` on noisy feed-card updates. Never call
                // `chats.get` here; only forward presentation-only `AvatarChanged` when an inline
                // hydrated `Chat` resolves to a canonical space and brings a new `avatar_asset_id`.
                let Some(ChatRef::Chat(chat)) = ch.chat else { return };
                let has_canonical = map::is_direct_chat(&chat)
                    || map::shared_open_chat_id(&chat).is_some()
                    || map::is_open_chat_id(&internal_id)
                    || self.chat_map.lookup_verified_oc(&internal_id).is_some();
                if !has_canonical {
                    tracing::debug!(internal_id = %internal_id, op, "ignored non-canonical chat update");
                    return;
                }
                let (ext_id, changed) = self.chat_map.record_chat(&chat, now);
                if changed {
                    self.chat_map.persist().await;
                }
                if !is_canonical_chat_space_id(&chat, &ext_id) {
                    tracing::debug!(internal_id = %internal_id, op, "ignored non-canonical chat update");
                    return;
                }
                if !self.is_pending_space_refresh_ready(pending_chats, &internal_id).await {
                    if map::space_metadata_with_id(&chat, &ext_id).avatar_asset_id.is_some() {
                        self.stage_pending_chat_event(
                            pending_chats,
                            &internal_id,
                            PendingChatEvent {
                                kind: PendingChatEventKind::SpaceUpdateAvatar { chat },
                                occurred_at,
                                feeder_entered_ms: batch_entered_ms,
                                staged_at: Instant::now(),
                                space_lookup_ms: 0,
                            },
                            batch_entered_ms,
                        )
                        .await;
                    }
                    return;
                }
                let prev_meta = self.canonical_cached_space_meta(&internal_id).await;
                let last_emitted = if let Some(queued) = pending_chats.take_chat(&internal_id) {
                    self.flush_pending_chat(&internal_id, &ext_id, queued).await
                } else {
                    None
                };
                let effective_prev = match last_emitted {
                    Some(m) => m,
                    None => prev_meta,
                };
                let candidate_meta = map::space_metadata_with_id(&chat, &ext_id);
                if candidate_meta.avatar_asset_id.is_some()
                    && effective_prev.as_ref().is_none_or(|p| p.avatar_asset_id != candidate_meta.avatar_asset_id)
                {
                    let next_meta = self.cache_space_meta(&internal_id, &chat, &ext_id, now).await;
                    self.emit_space_avatar_changed(&internal_id, next_meta, occurred_at, batch_entered_ms, 0).await;
                }
            }
            "upsert" => match ch.chat {
                Some(ChatRef::Chat(chat)) => {
                    let has_canonical = map::is_direct_chat(&chat)
                        || map::shared_open_chat_id(&chat).is_some()
                        || map::is_open_chat_id(&internal_id)
                        || self.chat_map.lookup_verified_oc(&internal_id).is_some();
                    if has_canonical {
                        let prev_meta = self.canonical_cached_space_meta(&internal_id).await;
                        let (ext_id, changed) = self.chat_map.record_chat(&chat, now);
                        if changed {
                            self.chat_map.persist().await;
                        }
                        if !is_canonical_chat_space_id(&chat, &ext_id) {
                            tracing::debug!(internal_id = %internal_id, op, "suppressed non-canonical inline upsert");
                            return;
                        }
                        let had_refresh = pending_chats.pending_space_refresh_version(&internal_id).is_some();
                        let pre_cached = if had_refresh {
                            Some(self.cache_space_meta(&internal_id, &chat, &ext_id, now).await)
                        } else {
                            None
                        };
                        let last_emitted = if let Some(queued) = pending_chats.take_chat(&internal_id) {
                            self.flush_pending_chat(&internal_id, &ext_id, queued).await
                        } else {
                            None
                        };
                        let next_meta = match (pre_cached, &last_emitted) {
                            (Some(m), other) if *other != Some(None) => m,
                            _ => self.cache_space_meta(&internal_id, &chat, &ext_id, now).await,
                        };
                        let effective_prev = match &last_emitted {
                            Some(m) => m.as_ref(),
                            None => prev_meta.as_ref(),
                        };
                        self.emit_space_upsert_if_changed(
                            &internal_id,
                            effective_prev,
                            next_meta,
                            occurred_at,
                            batch_entered_ms,
                            0,
                        )
                        .await;
                    } else {
                        let prev_meta = self.canonical_cached_space_meta(&internal_id).await;
                        let space_started = Instant::now();
                        let resolution =
                            self.resolve_realtime_space_id_for_queue(&internal_id, deadline, pending_chats).await;
                        let space_lookup_ms = space_started.elapsed().as_millis() as u64;
                        match resolution {
                            RealtimeSpaceResolution::Ready(ext_id) => {
                                let last_emitted = if let Some(queued) = pending_chats.take_chat(&internal_id) {
                                    self.flush_pending_chat(&internal_id, &ext_id, queued).await
                                } else {
                                    None
                                };
                                if !is_canonical_chat_space_id(&chat, &ext_id) {
                                    tracing::debug!(
                                        internal_id = %internal_id,
                                        op,
                                        "suppressed non-canonical SpaceUpdated from inline upsert"
                                    );
                                    return;
                                }
                                let next_meta =
                                    self.cache_space_meta(&internal_id, &chat, &ext_id, Instant::now()).await;
                                let effective_prev = match &last_emitted {
                                    Some(m) => m.as_ref(),
                                    None => prev_meta.as_ref(),
                                };
                                self.emit_space_upsert_if_changed(
                                    &internal_id,
                                    effective_prev,
                                    next_meta,
                                    occurred_at,
                                    batch_entered_ms,
                                    space_lookup_ms,
                                )
                                .await;
                            }
                            RealtimeSpaceResolution::Pending => {
                                self.stage_pending_chat_event(
                                    pending_chats,
                                    &internal_id,
                                    PendingChatEvent {
                                        kind: PendingChatEventKind::SpaceUpsertInline {
                                            chat,
                                            prev_meta,
                                            awaiting_fetch: false,
                                        },
                                        occurred_at,
                                        feeder_entered_ms: batch_entered_ms,
                                        staged_at: Instant::now(),
                                        space_lookup_ms,
                                    },
                                    batch_entered_ms,
                                )
                                .await;
                            }
                        }
                    }
                }
                None | Some(ChatRef::Id(_)) => {
                    if pending_chats.has_chat(&internal_id)
                        && self.is_pending_space_refresh_ready(pending_chats, &internal_id).await
                        && let Some(ext) = self.lookup_cached_external_space_id(&internal_id, now).await
                        && let Some(queued) = pending_chats.take_chat(&internal_id)
                    {
                        let _ = self.flush_pending_chat(&internal_id, &ext, queued).await;
                    }
                    let (prev_meta, observed_version) = match self.space_cache.lock().await.get(&internal_id) {
                        Some(entry) => {
                            (is_canonical_space_meta(&entry.meta).then(|| entry.meta.clone()), entry.version)
                        }
                        None => (None, 0),
                    };
                    let st = self.link.state();
                    if !st.has_feature("im.v1") || !st.has_scope("chats.read") {
                        return;
                    }
                    if pending_chats.has_chat(&internal_id) || self.chat_map.is_fetch_timed_out(&internal_id, now) {
                        self.stage_pending_chat_event(
                            pending_chats,
                            &internal_id,
                            PendingChatEvent {
                                kind: PendingChatEventKind::SpaceUpsertRefresh {
                                    prev_meta,
                                    observed_version,
                                    awaiting_fetch: false,
                                },
                                occurred_at,
                                feeder_entered_ms: batch_entered_ms,
                                staged_at: Instant::now(),
                                space_lookup_ms: 0,
                            },
                            batch_entered_ms,
                        )
                        .await;
                        return;
                    }
                    let space_started = Instant::now();
                    let Some(mut rx) = self.start_or_join_bg_chat_fetch(&internal_id) else {
                        self.stage_pending_chat_event(
                            pending_chats,
                            &internal_id,
                            PendingChatEvent {
                                kind: PendingChatEventKind::SpaceUpsertRefresh {
                                    prev_meta,
                                    observed_version,
                                    awaiting_fetch: false,
                                },
                                occurred_at,
                                feeder_entered_ms: batch_entered_ms,
                                staged_at: Instant::now(),
                                space_lookup_ms: 0,
                            },
                            batch_entered_ms,
                        )
                        .await;
                        return;
                    };
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    let wait_res = if remaining.is_zero() {
                        None
                    } else {
                        match tokio::time::timeout(remaining, rx.wait_for(Option::is_some)).await {
                            Ok(Ok(done)) => Some(done.as_ref().expect("wait_for guarantees Some").clone()),
                            Ok(Err(_)) | Err(_) => None,
                        }
                    };
                    let space_lookup_ms = space_started.elapsed().as_millis() as u64;
                    match wait_res {
                        Some(Ok(next_meta)) => {
                            self.emit_space_upsert_if_changed(
                                &internal_id,
                                prev_meta.as_ref(),
                                next_meta,
                                occurred_at,
                                batch_entered_ms,
                                space_lookup_ms,
                            )
                            .await;
                        }
                        Some(Err(err)) if err.code != ChannelErrorCode::NetworkTimeout => {
                            tracing::debug!(
                                internal_id = %internal_id,
                                error = %err,
                                "background chats.get failed during chat upsert change; keeping prior space_cache"
                            );
                        }
                        Some(Err(_)) | None => {
                            tracing::debug!(
                                internal_id = %internal_id,
                                "realtime chats.get exceeded enrichment budget on chat upsert; staging refresh"
                            );
                            self.stage_pending_chat_event(
                                pending_chats,
                                &internal_id,
                                PendingChatEvent {
                                    kind: PendingChatEventKind::SpaceUpsertRefresh {
                                        prev_meta,
                                        observed_version,
                                        awaiting_fetch: false,
                                    },
                                    occurred_at,
                                    feeder_entered_ms: batch_entered_ms,
                                    staged_at: Instant::now(),
                                    space_lookup_ms,
                                },
                                batch_entered_ms,
                            )
                            .await;
                        }
                    }
                }
            },
            _ => {}
        }
    }
    async fn build_message_created_event(
        &self,
        msg: &GwMessage,
        self_id: &str,
        actor_origin: ActorOrigin,
        is_backfill: bool,
    ) -> MessageCreatedEvent {
        let space_id = RemoteSpaceId::from(self.resolve_external_space_id(&msg.chat).await);
        let mut ev = map::message_created(msg, self_id, actor_origin, is_backfill, space_id);
        self.enrich_self_principal(&mut ev.sender);
        ev
    }

    async fn cache_space_meta(&self, internal_id: &str, chat: &Chat, ext_id: &str, now: Instant) -> SpaceMetadata {
        cache_space_meta_into(&self.space_cache, &self.chat_map, internal_id, chat, ext_id, now).await
    }

    async fn lookup_cached_external_space_id(&self, internal_id: &str, now: Instant) -> Option<String> {
        if let InternalLookup::Hit(ext) = self.chat_map.lookup_external(internal_id, now) {
            return Some(ext);
        }
        if let Some(entry) = self.space_cache.lock().await.get(internal_id)
            && now < entry.expires_at
        {
            return Some(entry.meta.space_id.as_str().to_string());
        }
        None
    }

    fn is_chat_fetch_inflight(&self, internal_id: &str) -> bool {
        self.inflight_chats.lock().unwrap_or_else(|e| e.into_inner()).contains_key(internal_id)
    }

    async fn fetch_chat_by_internal(&self, internal_id: &str) -> Result<SpaceMetadata, ChannelError> {
        loop {
            let now = Instant::now();
            if let Some(entry) = self.space_cache.lock().await.get(internal_id)
                && now < entry.expires_at
            {
                return Ok(entry.meta.clone());
            }
            let st = self.link.state();
            if !st.has_feature("im.v1") || !st.has_scope("chats.read") {
                let reason = if !st.has_feature("im.v1") {
                    CapabilityGapReason::PlatformUnsupported
                } else {
                    CapabilityGapReason::MissingPermission { scope_code: "chats.read".to_string() }
                };
                return Err(ChannelError::capability_unsupported(CapabilityKey::Audience, reason));
            }
            let (tx, mut guard) = match acquire_flight_slot_arc(
                &self.inflight_chats,
                internal_id,
                None,
                Some(Arc::clone(&self.chat_ready_notify)),
            ) {
                FlightSlotArc::Waiter(mut rx) => {
                    if let Ok(done) = rx.wait_for(Option::is_some).await {
                        return done.as_ref().expect("wait_for guarantees Some").clone();
                    }
                    continue;
                }
                FlightSlotArc::Leader { tx, guard } => (tx, guard),
                FlightSlotArc::Full => unreachable!("unbounded slot"),
            };
            let started = Instant::now();
            let res = match self.link.call::<Chat>("chats.get", json!({ "chat": internal_id })).await {
                Ok(chat) => {
                    let recorded_at = Instant::now();
                    let (ext_id, changed, meta) = record_and_cache_space_meta_into(
                        &self.space_cache,
                        &self.chat_map,
                        internal_id,
                        &chat,
                        recorded_at,
                        Some(&mut guard),
                    )
                    .await;
                    if changed {
                        self.chat_map.persist().await;
                    }
                    tracing::debug!(
                        elapsed_ms = started.elapsed().as_millis() as u64,
                        kind = %chat.kind,
                        resolved_oc = map::is_open_chat_id(&ext_id),
                        "fetched chat metadata via single-flight chats.get"
                    );
                    Ok(meta)
                }
                Err(e) => {
                    tracing::warn!(
                        elapsed_ms = started.elapsed().as_millis() as u64,
                        chat_id = %internal_id,
                        error = %e,
                        "chats.get failed; leaving chat mapping retryable"
                    );
                    Err(self.gw_err_with(e, NotFoundKind::Space, Some("chats.read")).await)
                }
            };
            drop(guard);
            let _ = tx.send(Some(res.clone()));
            return res;
        }
    }

    /// Resolves `internal_id` for on-demand RPCs using the full `call_timeout` (single-flight).
    async fn resolve_external_space_id(&self, internal_id: &str) -> String {
        if map::is_open_chat_id(internal_id) || !is_valid_opaque_id(internal_id) {
            return internal_id.to_string();
        }
        if let InternalLookup::Hit(ext) = self.chat_map.lookup_external(internal_id, Instant::now()) {
            return ext;
        }
        let st = self.link.state();
        if !st.has_feature("im.v1") || !st.has_scope("chats.read") {
            return internal_id.to_string();
        }
        match self.fetch_chat_by_internal(internal_id).await {
            Ok(meta) => meta.space_id.as_str().to_string(),
            Err(_) => internal_id.to_string(),
        }
    }

    fn start_or_join_bg_chat_fetch(
        &self,
        internal_id: &str,
    ) -> Option<watch::Receiver<Option<Result<SpaceMetadata, ChannelError>>>> {
        let (tx, guard) = match acquire_flight_slot_arc(
            &self.inflight_chats,
            internal_id,
            Some(crate::chat_map::BG_CHAT_FETCH_INFLIGHT_MAX),
            Some(Arc::clone(&self.chat_ready_notify)),
        ) {
            FlightSlotArc::Waiter(rx) => return Some(rx),
            FlightSlotArc::Full => return None,
            FlightSlotArc::Leader { tx, guard } => (tx, guard),
        };
        let rx = tx.subscribe();
        let link = Arc::clone(&self.link);
        let chat_map = Arc::clone(&self.chat_map);
        let space_cache = Arc::clone(&self.space_cache);
        let bg_chat_sem = Arc::clone(&self.bg_chat_sem);
        let mut stop_rx = self.stop_rx.clone();
        let bg_timeout = self.settings.timing.call_timeout.min(BG_CHAT_FETCH_TIMEOUT);
        let internal_owned = internal_id.to_string();

        tokio::spawn(async move {
            let mut guard = guard;
            let _permit = tokio::select! {
                biased;
                () = wait_for_stop(&mut stop_rx) => return,
                acquired = bg_chat_sem.acquire_owned() => match acquired {
                    Ok(p) => p,
                    Err(_) => return,
                },
            };
            let started = Instant::now();
            let outcome = tokio::select! {
                biased;
                () = wait_for_stop(&mut stop_rx) => return,
                timed = tokio::time::timeout(
                    bg_timeout,
                    link.call::<Chat>("chats.get", json!({ "chat": &internal_owned })),
                ) => timed,
            };
            let res = match outcome {
                Ok(Ok(chat)) => {
                    let recorded_at = Instant::now();
                    let (ext_id, changed, meta) = record_and_cache_space_meta_into(
                        &space_cache,
                        &chat_map,
                        &internal_owned,
                        &chat,
                        recorded_at,
                        Some(&mut guard),
                    )
                    .await;
                    if changed {
                        chat_map.persist().await;
                    }
                    tracing::debug!(
                        elapsed_ms = started.elapsed().as_millis() as u64,
                        kind = %chat.kind,
                        resolved_oc = map::is_open_chat_id(&ext_id),
                        "fetched chat metadata via single-flight background chats.get"
                    );
                    Ok(meta)
                }
                Ok(Err(e)) => {
                    if matches!(e, GwError::Timeout) {
                        chat_map.record_fetch_timeout(&internal_owned, Instant::now());
                    }
                    tracing::warn!(
                        elapsed_ms = started.elapsed().as_millis() as u64,
                        chat_id = %internal_owned,
                        error = %e,
                        "background chats.get failed; staging or retrying later"
                    );
                    let mapped = if e.code() == Some("session") {
                        let _ = link.check().await;
                        if link.state().session == Session::Locked {
                            ChannelError::simple(
                                ChannelErrorCode::SessionLocked,
                                RetryDirective::Never,
                                ErrorScope::Connection,
                            )
                            .with_platform_raw_code("session")
                        } else {
                            map::map_gw_error(e, NotFoundKind::Space, Some("chats.read"))
                        }
                    } else {
                        map::map_gw_error(e, NotFoundKind::Space, Some("chats.read"))
                    };
                    Err(mapped)
                }
                Err(_elapsed) => {
                    chat_map.record_fetch_timeout(&internal_owned, Instant::now());
                    tracing::warn!(
                        elapsed_ms = started.elapsed().as_millis() as u64,
                        chat_id = %internal_owned,
                        "background chats.get exceeded outer timeout"
                    );
                    Err(map::map_gw_error(GwError::Timeout, NotFoundKind::Space, Some("chats.read")))
                }
            };
            drop(guard);
            let _ = tx.send(Some(res));
        });

        Some(rx)
    }

    fn maybe_spawn_bg_chat_fetch(&self, internal_id: &str, now: Instant) -> bool {
        if self.chat_map.is_fetch_timed_out(internal_id, now) {
            return false;
        }
        let st = self.link.state();
        if !st.has_feature("im.v1") || !st.has_scope("chats.read") {
            return false;
        }
        self.start_or_join_bg_chat_fetch(internal_id).is_some()
    }

    async fn resolve_realtime_space_id(
        &self,
        internal_id: &str,
        deadline: Instant,
        has_pending: bool,
    ) -> RealtimeSpaceResolution {
        if map::is_open_chat_id(internal_id) || !is_valid_opaque_id(internal_id) {
            return RealtimeSpaceResolution::Ready(internal_id.to_string());
        }
        let now = Instant::now();
        if let Some(ext) = self.lookup_cached_external_space_id(internal_id, now).await {
            return RealtimeSpaceResolution::Ready(ext);
        }
        let st = self.link.state();
        if !st.has_feature("im.v1") || !st.has_scope("chats.read") {
            return if has_pending {
                RealtimeSpaceResolution::Pending
            } else {
                RealtimeSpaceResolution::Ready(internal_id.to_string())
            };
        }
        if has_pending || self.chat_map.is_fetch_timed_out(internal_id, now) {
            return RealtimeSpaceResolution::Pending;
        }
        let Some(mut rx) = self.start_or_join_bg_chat_fetch(internal_id) else {
            return RealtimeSpaceResolution::Pending;
        };
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return RealtimeSpaceResolution::Pending;
        }
        match tokio::time::timeout(remaining, rx.wait_for(Option::is_some)).await {
            Ok(Ok(done)) => match done.as_ref().expect("wait_for guarantees Some") {
                Ok(meta) => RealtimeSpaceResolution::Ready(meta.space_id.as_str().to_string()),
                Err(err) if err.code == ChannelErrorCode::NetworkTimeout => RealtimeSpaceResolution::Pending,
                Err(_) => RealtimeSpaceResolution::Ready(internal_id.to_string()),
            },
            Ok(Err(_)) => RealtimeSpaceResolution::Pending,
            Err(_elapsed) => {
                tracing::debug!(
                    chat_id = %internal_id,
                    "realtime chats.get exceeded enrichment budget; staging chat events until resolved"
                );
                RealtimeSpaceResolution::Pending
            }
        }
    }

    pub(crate) async fn resolve_internal_space_id(
        &self,
        space_id: &RemoteSpaceId,
        field_name: &'static str,
    ) -> Result<String, ChannelError> {
        let raw = space_id.as_str();
        if !is_valid_opaque_id(raw) {
            return Err(ChannelError::invalid_field(field_name, "invalid_opaque_id"));
        }
        if !raw.starts_with(map::OPEN_CHAT_ID_PREFIX) {
            return Ok(raw.to_string());
        }
        if !map::is_open_chat_id(raw) {
            return Err(ChannelError::invalid_field(field_name, "invalid_open_chat_id"));
        }
        loop {
            if let Some(internal) = self.chat_map.lookup_internal(raw) {
                return Ok(internal);
            }
            let st = self.link.state();
            if !st.has_feature("im.v1") {
                return Err(ChannelError::capability_unsupported(
                    CapabilityKey::Audience,
                    CapabilityGapReason::PlatformUnsupported,
                ));
            }
            if !st.has_scope("chats.read") {
                return Err(ChannelError::missing_permission("chats.read"));
            }
            let (tx, guard) = match acquire_flight_slot(&self.inflight_resolves, raw) {
                FlightSlot::Waiter(mut rx) => {
                    if let Ok(done) = rx.wait_for(Option::is_some).await {
                        return done.as_ref().expect("wait_for guarantees Some").clone();
                    }
                    continue;
                }
                FlightSlot::Leader { tx, guard } => (tx, guard),
            };
            let started = Instant::now();
            let res = match self.link.call::<Chat>("chats.resolve", json!({ "oc": raw })).await {
                Ok(chat) => {
                    let valid_mapping = is_valid_opaque_id(&chat.id)
                        && !chat.id.starts_with(map::OPEN_CHAT_ID_PREFIX)
                        && map::shared_open_chat_id(&chat) == Some(raw);
                    if !valid_mapping {
                        tracing::warn!(kind = %chat.kind, "chats.resolve returned non-matching chat mapping");
                        Err(ChannelError::simple(
                            ChannelErrorCode::SpaceNotFound,
                            RetryDirective::Never,
                            ErrorScope::TargetSpace,
                        ))
                    } else {
                        let recorded_at = Instant::now();
                        let (_ext_id, changed, _) = record_and_cache_space_meta_into(
                            &self.space_cache,
                            &self.chat_map,
                            &chat.id,
                            &chat,
                            recorded_at,
                            None,
                        )
                        .await;
                        if changed {
                            self.chat_map.persist().await;
                        }
                        self.chat_ready_notify.notify_one();
                        tracing::debug!(
                            elapsed_ms = started.elapsed().as_millis() as u64,
                            kind = %chat.kind,
                            "resolved open chat id via single-flight chats.resolve"
                        );
                        Ok(chat.id)
                    }
                }
                Err(e) => {
                    tracing::warn!(elapsed_ms = started.elapsed().as_millis() as u64, error = %e, "chats.resolve failed");
                    Err(self.gw_err_with(e, NotFoundKind::Space, Some("chats.read")).await)
                }
            };
            drop(guard);
            let _ = tx.send(Some(res.clone()));
            return res;
        }
    }
}

#[async_trait]
impl ChannelDriver for OpenLarkDriver {
    async fn hello(&self) -> Result<ChannelHello, ChannelError> {
        let identity = self.wait_for_identity().await?;
        let st = self.link.state();
        let (auth_state, write_policy, _, _) = self.compute_runtime_state(&st).await;
        let tenant = self.classify_tenant(&identity);
        let account_mode = Self::account_mode_of(&identity);
        let enabled = self.enabled_caps.lock().await.clone();
        let capabilities = build_capabilities(&st, account_mode, write_policy, tenant.kind, enabled.as_ref());
        let self_org_profile = if capabilities.directory.is_usable() {
            self.fetch_self_org_profile(&identity, &st, &tenant).await
        } else {
            None
        };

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
            *guard = Some(req.enabled_capabilities.into_iter().collect());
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
                    if hub.earliest_pos > 0 && pos < hub.earliest_pos.saturating_sub(1) {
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
        let st = self.link.state();
        if !st.has_feature("im.v1") || !st.has_scope("chats.read") {
            let reason = if !st.has_feature("im.v1") {
                CapabilityGapReason::PlatformUnsupported
            } else {
                CapabilityGapReason::MissingPermission { scope_code: "chats.read".to_string() }
            };
            return Err(ChannelError::capability_unsupported(CapabilityKey::Audience, reason));
        }
        let internal_id = self.resolve_internal_space_id(space_id, "space_id").await?;
        self.fetch_chat_by_internal(&internal_id).await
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
        let page: ChatListPage = self.gw_scoped("chats.list", Value::Object(params), Some("chats.read")).await?;
        let (ext_ids, changed) = self.chat_map.record_chats(&page.items, Instant::now());
        if changed {
            self.chat_map.persist().await;
        }
        self.chat_ready_notify.notify_one();
        let spaces = page
            .items
            .iter()
            .zip(ext_ids.iter())
            .map(|(chat, ext_id)| map::space_metadata_with_id(chat, ext_id))
            .collect();
        Ok(SpaceListPage { spaces, next_page_token: page.next_cursor })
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
        let internal_chat = self.resolve_internal_space_id(&req.space_id, "space_id").await?;
        let mut params = Map::new();
        params.insert("chat".to_string(), json!(internal_chat));
        if let Some(tok) = req.page_token {
            params.insert("cursor".to_string(), json!(tok));
        }
        if let Some(lim) = req.limit {
            params.insert("limit".to_string(), json!(lim.clamp(1, GATEWAY_MEMBERS_MAX)));
        }
        let page: ChatMembersPage = match self.link.call("chats.members", Value::Object(params)).await {
            Ok(p) => p,
            Err(e) => return Err(self.gw_err_with(e, NotFoundKind::Space, Some("chats.read")).await),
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
        let next_page_token = page.next_cursor.filter(|t| !t.trim().is_empty());
        let complete = next_page_token.is_none() && page.complete.unwrap_or(false);
        Ok(MemberListPage { members, next_page_token, complete })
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
                    Err(GwError::Rpc { code, .. }) if code.as_str() == "scope" => {
                        missing_scopes.push(MissingScopeNotice {
                            scope_code: "people.read".to_string(),
                            purpose_code: "profile_lookup".to_string(),
                        });
                    }
                    Err(e) => return Err(self.gw_err_with(e, NotFoundKind::Message, Some("people.read")).await),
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
        let _ = self.check_write_guard(&req.expected_sender, req.expected_mode).await?;
        Err(ChannelError::capability_unsupported(CapabilityKey::Signals, CapabilityGapReason::PlatformUnsupported))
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
        let mut events = Vec::new();
        let mut positions = Vec::with_capacity(req.locators.len());
        for loc in &req.locators {
            if !loc.is_valid() {
                return Err(ChannelError::invalid_field("locators", "invalid_message_locator"));
            }
            let Some(msg_id) = locator_primary_id(loc) else {
                positions.push(None);
                continue;
            };
            match self.link.call::<GwMessage>("messages.get", json!({ "message": msg_id })).await {
                Ok(m) => {
                    if map::is_system_message(&m) {
                        positions.push(None);
                        continue;
                    }
                    let plugin_idem = if m.sender.id == self_id {
                        let (preview, _) = map::message_content(&m, &self_id);
                        self.idem.lock().await.lookup_plugin_echo(
                            &m.id,
                            m.om.as_deref(),
                            &m.chat,
                            &preview.plain_fallback,
                        )
                    } else {
                        None
                    };
                    let origin = map::resolve_actor_origin(&m.sender.id, &self_id, plugin_idem, false);
                    let ev = self.build_message_created_event(&m, &self_id, origin, true).await;
                    positions.push(Some(events.len()));
                    events.push(ev);
                }
                Err(GwError::Rpc { code, lark_code, .. })
                    if code.as_str() == "not_found" || lark_code == Some(map::LARK_CODE_MESSAGE_WITHDRAWN) =>
                {
                    positions.push(None);
                }
                Err(e) => return Err(self.gw_err_with(e, NotFoundKind::Message, Some("messages.read")).await),
            }
        }
        self.hydrate_message_reactions(&mut events, &self_id).await;
        let mut slots: Vec<Option<MessageCreatedEvent>> = events.into_iter().map(Some).collect();
        let out = positions.into_iter().map(|idx| idx.and_then(|i| slots[i].take())).collect();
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
        let internal_chat = self.resolve_internal_space_id(&req.space_id, "space_id").await?;
        let max_lim = self.build_limits().clamped_to_ceiling().history_max_limit as u32;
        let limit = req.limit.clamp(1, max_lim.min(GATEWAY_HISTORY_MAX));
        let mut params = Map::new();
        params.insert("chat".to_string(), json!(internal_chat));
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
            Err(e) => return Err(self.gw_err_with(e, NotFoundKind::Space, Some("messages.read")).await),
        };
        let passed_window = match req.order {
            HistoryOrder::Asc => page.items.iter().any(|m| m.created_ms >= req.to_ms.as_i64()),
            HistoryOrder::Desc => page.items.iter().any(|m| m.created_ms < req.from_ms.as_i64()),
        };
        let self_id = st.identity.map(|i| i.user.id).unwrap_or_default();
        let mut messages = Vec::new();
        for m in page.items {
            if !map::is_system_message(&m) && m.created_ms >= req.from_ms.as_i64() && m.created_ms < req.to_ms.as_i64()
            {
                let origin = if m.sender.id == self_id { ActorOrigin::SelfManual } else { ActorOrigin::Peer };
                messages.push(self.build_message_created_event(&m, &self_id, origin, true).await);
            }
        }
        self.hydrate_message_reactions(&mut messages, &self_id).await;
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
        let internal_chat = self.resolve_internal_space_id(&req.space_id, "space_id").await?;
        let max_lim = self.build_limits().clamped_to_ceiling().history_max_limit as u32;
        let limit = req.limit.clamp(1, max_lim.min(GATEWAY_HISTORY_MAX));
        let mut params = Map::new();
        params.insert("chat".to_string(), json!(internal_chat));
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
            Err(e) => return Err(self.gw_err_with(e, NotFoundKind::Thread, Some("messages.read")).await),
        };
        let self_id = st.identity.map(|i| i.user.id).unwrap_or_default();
        let mut messages = Vec::new();
        for m in page.items {
            if !map::is_system_message(&m) {
                let origin = if m.sender.id == self_id { ActorOrigin::SelfManual } else { ActorOrigin::Peer };
                messages.push(self.build_message_created_event(&m, &self_id, origin, true).await);
            }
        }
        self.hydrate_message_reactions(&mut messages, &self_id).await;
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

    async fn expand_forward(&self, _req: ExpandForwardReq) -> Result<ForwardedBundle, ChannelError> {
        Err(ChannelError::capability_unsupported(CapabilityKey::History, CapabilityGapReason::PlatformUnsupported))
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
        let resolved_filter_space = match &req.space_id {
            Some(sp) => Some(self.resolve_internal_space_id(sp, "space_id").await?),
            None => None,
        };
        let mut params = Map::new();
        params.insert("query".to_string(), json!(req.query));
        if let Some(internal_chat) = resolved_filter_space.as_deref() {
            params.insert("chat".to_string(), json!(internal_chat));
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
            message: String,
            chat: String,
            #[serde(default)]
            sender: Option<String>,
            #[serde(default)]
            sender_kind: Option<String>,
            #[serde(default)]
            sender_name: Option<String>,
            #[serde(default, rename = "type")]
            content_type: Option<String>,
            #[serde(default)]
            lark_type: Option<String>,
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

        let res: GwSearchRes = self.gw_scoped("search.messages", Value::Object(params), Some("search.read")).await?;
        let self_id = st.identity.map(|i| i.user.id).unwrap_or_default();
        let mut messages = Vec::new();
        for hit in res.items {
            if !is_valid_opaque_id(&hit.message) {
                continue;
            }
            let raw_chat = if is_valid_opaque_id(&hit.chat) {
                Some(hit.chat.as_str())
            } else {
                req.space_id.as_ref().map(RemoteSpaceId::as_str)
            };
            let Some(raw_chat) = raw_chat else {
                continue;
            };
            // Prefer hydrating full message via `messages.get` when available; fall back to search hit.
            if let Ok(full) = self.link.call::<GwMessage>("messages.get", json!({ "message": &hit.message })).await {
                if map::is_system_message(&full) {
                    continue;
                }
                let origin = if full.sender.id == self_id { ActorOrigin::SelfManual } else { ActorOrigin::Peer };
                messages.push(self.build_message_created_event(&full, &self_id, origin, true).await);
            } else {
                if map::is_system_search_hit(
                    hit.sender.as_deref(),
                    hit.sender_kind.as_deref(),
                    hit.content_type.as_deref(),
                    hit.lark_type.as_deref(),
                ) {
                    continue;
                }
                let space_id = self.resolve_external_space_id(raw_chat).await;
                let sender_id = hit.sender.unwrap_or_else(|| "unknown".to_string());
                let origin = if sender_id == self_id { ActorOrigin::SelfManual } else { ActorOrigin::Peer };
                let sender = PrincipalRef::human(sender_id, hit.sender_name.unwrap_or_else(|| "User".to_string()));
                messages.push(MessageCreatedEvent {
                    locator: MessageLocator::from_source(space_id, hit.message),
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

        let internal_chat = self.resolve_internal_space_id(&req.target.space_id, "target.space_id").await?;
        let outbound_rich = st.has_feature("outbound_rich.v1");
        let (method, mut params) = build_send_rpc(&req.target, &internal_chat, outbound_rich)?;
        map::attach_outbound_body(&mut params, &rendered, true);
        params.insert("idempotency_key".to_string(), json!(gateway_idempotency_key(req.idempotency_key.as_str())));
        params.insert("expected_sender".to_string(), json!(req.expected_sender.as_str()));

        #[derive(Deserialize)]
        struct GwSendRes {
            id: String,
            #[serde(default)]
            om: Option<String>,
            #[serde(default)]
            thread: Option<String>,
            #[serde(default)]
            created_ms: Option<i64>,
        }

        let plain_sig = req.content.plain_fallback.clone();
        self.pacer.lock().await.check_ready(Instant::now())?;
        // Key in-flight echo matching by internal gateway chat id so inbound gateway changes match directly.
        self.idem.lock().await.begin_inflight_send(&internal_chat, &plain_sig, req.idempotency_key.clone());

        let gw_res = self.link.call::<GwSendRes>(method, Value::Object(params)).await;
        let res = match gw_res {
            Ok(v) => {
                self.pacer.lock().await.record_success();
                v
            }
            Err(e) => {
                self.idem.lock().await.end_inflight_send(&internal_chat, &plain_sig, &req.idempotency_key);
                let mapped = self.gw_err_with(e, NotFoundKind::Space, Some("messages.send")).await;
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
                platform_id: res.om.as_deref().filter(|s| is_valid_opaque_id(s)).map(PlatformMessageId::from),
            },
            thread_id,
            sent_at: res.created_ms.map(TimestampMs::new).unwrap_or_else(TimestampMs::now_utc),
            native_url: None,
            degradations,
        };
        {
            let mut idem = self.idem.lock().await;
            idem.record(&req.idempotency_key, "send", payload_hash, StoredReceipt::Send(receipt.clone()));
            idem.end_inflight_send(&internal_chat, &plain_sig, &req.idempotency_key);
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
        if st.has_feature("outbound_rich.v1") {
            params.insert("expected_sender".to_string(), json!(req.expected_sender.as_str()));
        }

        #[derive(Deserialize)]
        struct GwEditRes {
            #[serde(default)]
            edited_ms: Option<i64>,
        }
        let res: GwEditRes = match self.link.call("messages.edit", Value::Object(params)).await {
            Ok(v) => v,
            Err(e) => return Err(self.gw_err_with(e, NotFoundKind::Message, Some("messages.send")).await),
        };
        let receipt = EditReceipt {
            locator: req.target,
            edited_at: res.edited_ms.map(TimestampMs::new).unwrap_or_else(TimestampMs::now_utc),
            revision: None,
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
            Err(e) => Err(self.gw_err_with(e, NotFoundKind::Message, Some("messages.recall")).await),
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
        let is_add = matches!(req.op, ReactionOp::Add);
        let params = json!({ "message": msg_id, "emoji": lark_emoji });
        self.record_recent_plugin_reaction(msg_id, &lark_emoji, is_add).await;

        let val = match self.link.call::<Value>(method, params).await {
            Ok(v) => v,
            Err(e) => {
                let _ = self.consume_recent_plugin_reaction(msg_id, &lark_emoji, is_add).await;
                return Err(self.gw_err_with(e, NotFoundKind::Message, Some("reactions.write")).await);
            }
        };
        let receipt = match req.op {
            ReactionOp::Add => {
                let rid = val
                    .get("reaction")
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

    async fn ack_interaction(&self, _interaction_id: &InteractionId, _ack: InteractionAck) -> Result<(), ChannelError> {
        Err(ChannelError::capability_unsupported(CapabilityKey::Interactivity, CapabilityGapReason::ModeUnsupported))
    }

    async fn open_turn(&self, req: OpenTurnReq) -> Result<TurnHandle, ChannelError> {
        let _ = self.check_write_guard(&req.expected_sender, req.expected_mode).await?;
        Err(ChannelError::capability_unsupported(CapabilityKey::LiveTurn, CapabilityGapReason::ModeUnsupported))
    }

    async fn push_turn_event(&self, _req: TurnEventReq) -> Result<(), ChannelError> {
        Err(ChannelError::capability_unsupported(CapabilityKey::LiveTurn, CapabilityGapReason::ModeUnsupported))
    }

    async fn close_turn(&self, req: CloseTurnReq) -> Result<TurnReceipt, ChannelError> {
        let _ = self.check_write_guard(&req.expected_sender, req.expected_mode).await?;
        Err(ChannelError::capability_unsupported(CapabilityKey::LiveTurn, CapabilityGapReason::ModeUnsupported))
    }

    async fn prompt_approval(&self, req: PromptApprovalReq) -> Result<MessageReceipt, ChannelError> {
        let _ = self.check_write_guard(&req.expected_sender, req.expected_mode).await?;
        Err(ChannelError::capability_unsupported(CapabilityKey::LiveTurn, CapabilityGapReason::ModeUnsupported))
    }

    async fn settle_approval(&self, req: SettleApprovalReq) -> Result<EditReceipt, ChannelError> {
        let _ = self.check_write_guard(&req.expected_sender, req.expected_mode).await?;
        Err(ChannelError::capability_unsupported(CapabilityKey::LiveTurn, CapabilityGapReason::ModeUnsupported))
    }

    async fn prompt_human_input(&self, req: PromptHumanInputReq) -> Result<MessageReceipt, ChannelError> {
        let _ = self.check_write_guard(&req.expected_sender, req.expected_mode).await?;
        Err(ChannelError::capability_unsupported(CapabilityKey::LiveTurn, CapabilityGapReason::ModeUnsupported))
    }

    async fn settle_human_input(&self, req: SettleHumanInputReq) -> Result<EditReceipt, ChannelError> {
        let _ = self.check_write_guard(&req.expected_sender, req.expected_mode).await?;
        Err(ChannelError::capability_unsupported(CapabilityKey::LiveTurn, CapabilityGapReason::ModeUnsupported))
    }

    async fn send_proactive_notify(&self, req: ProactiveNotifyReq) -> Result<MessageReceipt, ChannelError> {
        let _ = self.check_write_guard(&req.expected_sender, req.expected_mode).await?;
        Err(ChannelError::capability_unsupported(CapabilityKey::LiveTurn, CapabilityGapReason::ModeUnsupported))
    }

    async fn download_media(&self, req: MediaDownloadReq) -> Result<MediaPayload, ChannelError> {
        const CHAT_AVATAR_REF_PREFIX: &str = "a.c.";
        const USER_AVATAR_REF_PREFIX: &str = "a.u.";

        let asset_str = req.asset_id.as_str();
        if !is_valid_opaque_id(asset_str) || !map::is_safe_media_segment(asset_str) {
            return Err(ChannelError::invalid_field("asset_id", "invalid_url_segment"));
        }
        if req.max_bytes == 0 {
            return Err(ChannelError::invalid_field("max_bytes", "invalid_u64"));
        }
        let st = self.link.state();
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
            if !caps.attachments.spec().is_some_and(|a| !a.readable_kinds.is_empty()) {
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
            400 => {
                return Err(ChannelError::simple(
                    ChannelErrorCode::AttachmentInvalid,
                    RetryDirective::Never,
                    ErrorScope::Operation,
                ));
            }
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
            429 => {
                let retry_after_ms = extract_retry_after_ms(resp).await;
                return Err(ChannelError::rate_limited(retry_after_ms));
            }
            501 => {
                return Err(ChannelError::capability_unsupported(
                    CapabilityKey::Attachments,
                    CapabilityGapReason::PlatformUnsupported,
                ));
            }
            503 => {
                let _ = self.link.check().await;
                let code = if self.link.state().session == Session::Locked {
                    ChannelErrorCode::SessionLocked
                } else {
                    ChannelErrorCode::AuthExpired
                };
                return Err(ChannelError::simple(code, RetryDirective::Never, ErrorScope::Connection));
            }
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
        if req.bytes.is_empty() {
            return Err(ChannelError::simple(
                ChannelErrorCode::AttachmentInvalid,
                RetryDirective::Never,
                ErrorScope::Operation,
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
            200..=299 => {}
            400 | 404 => {
                return Err(ChannelError::simple(
                    ChannelErrorCode::AttachmentInvalid,
                    RetryDirective::Never,
                    ErrorScope::Operation,
                ));
            }
            401 => {
                return Err(ChannelError::simple(
                    ChannelErrorCode::AuthRevoked,
                    RetryDirective::Never,
                    ErrorScope::Connection,
                ));
            }
            403 => return Err(ChannelError::missing_permission("messages.send")),
            413 => {
                return Err(ChannelError::limit_exceeded(
                    ChannelErrorCode::ContentTooLarge,
                    "max_upload_bytes",
                    DEFAULT_MAX_ATTACHMENT_BYTES,
                    Some(size_bytes),
                ));
            }
            429 => {
                let retry_after_ms = extract_retry_after_ms(resp).await;
                return Err(ChannelError::rate_limited(retry_after_ms));
            }
            501 => {
                return Err(ChannelError::capability_unsupported(
                    CapabilityKey::Attachments,
                    CapabilityGapReason::PlatformUnsupported,
                ));
            }
            503 => {
                let _ = self.link.check().await;
                let code = if self.link.state().session == Session::Locked {
                    ChannelErrorCode::SessionLocked
                } else {
                    ChannelErrorCode::AuthExpired
                };
                return Err(ChannelError::simple(code, RetryDirective::Never, ErrorScope::Connection));
            }
            _ => {
                return Err(ChannelError::simple(
                    ChannelErrorCode::UpstreamUnavailable,
                    RetryDirective::Backoff,
                    ErrorScope::Operation,
                ));
            }
        }
        #[derive(Deserialize)]
        struct GwUploadRes {
            upload_ref: String,
        }
        let parsed: GwUploadRes = resp.json().await.map_err(|_| {
            ChannelError::simple(ChannelErrorCode::InternalError, RetryDirective::Never, ErrorScope::Operation)
        })?;
        if !is_valid_opaque_id(&parsed.upload_ref) {
            return Err(ChannelError::simple(
                ChannelErrorCode::InternalError,
                RetryDirective::Never,
                ErrorScope::Operation,
            ));
        }
        Ok(MediaUploadRes { asset_id: AssetId::from(parsed.upload_ref), sha256_hex, size_bytes })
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
        let tenant = self.classify_tenant(&identity);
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
                    if tenant.tenant_key.is_some() && rec.tenant_key != tenant.tenant_key {
                        continue;
                    }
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
                    if tenant.tenant_key.is_some() && rec.tenant_key != tenant.tenant_key {
                        continue;
                    }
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
        let identity = self.wait_for_identity().await?;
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
        let tenant_key = self.classify_tenant(&identity).tenant_key;
        let raw_ids: Vec<&str> = req.ids.iter().map(PrincipalId::as_str).collect();
        let batch: People = self.gw_scoped("people.batch", json!({ "users": raw_ids }), Some("people.read")).await?;
        let mut by_id: HashMap<String, OrgPersonRecord> = HashMap::new();
        {
            let mut book = self.name_book.lock().await;
            for p in &batch.people {
                if let Some(rec) = map::org_person_record(p, tenant_key.as_ref()) {
                    if tenant_key.is_some() && rec.tenant_key != tenant_key {
                        continue;
                    }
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
            let parsed = parse_dir_page_cursor(req.cursor.as_ref())?;
            let (gw_req_cursor, start, gw_req_limit) = match parsed {
                DirPageCursor::GatewayPage { gw_cursor } => (gw_cursor, 0, limit),
                DirPageCursor::PageSlice { offset, gw_limit, gw_cursor } => {
                    (gw_cursor, offset, gw_limit.max(offset.saturating_add(limit)).min(cap as usize))
                }
            };
            let mut params = Map::new();
            params.insert("department".to_string(), json!(parent_id.as_str()));
            params.insert("limit".to_string(), json!(gw_req_limit));
            if let Some(cur) = gw_req_cursor.as_deref() {
                params.insert("cursor".to_string(), json!(cur));
            }
            let page: GwOrgDepartment =
                self.gw_scoped("org.department", Value::Object(params), Some("org.read")).await?;
            let all: Vec<DepartmentRef> = page.sub_departments.iter().filter_map(map::department_ref).collect();
            let gw_next = page.cursor.filter(|s| !s.trim().is_empty());
            let (departments, next_cursor, has_more) =
                slice_gateway_page(all, start, limit, gw_req_limit, cap as usize, gw_req_cursor.as_deref(), gw_next);
            return Ok(DepartmentListPage { departments, next_cursor, has_more });
        }

        let start = parse_root_offset(req.cursor.as_ref())?;
        let root: GwOrgRoot = self.gw_scoped("org.root", json!({}), Some("org.read")).await?;
        let all: Vec<DepartmentRef> = root.departments.iter().filter_map(map::department_ref).collect();
        let end = start.saturating_add(limit).min(all.len());
        let departments = if start < all.len() { all[start..end].to_vec() } else { Vec::new() };
        let has_more = end < all.len();
        let next_cursor = has_more.then(|| SyncCursor::from(format!("{DIR_OFFSET_PREFIX}{end}")));
        Ok(DepartmentListPage { departments, next_cursor, has_more })
    }

    async fn directory_list_department_members(
        &self,
        req: DepartmentMembersReq,
    ) -> Result<OrgPersonPage, ChannelError> {
        let identity = self.wait_for_identity().await?;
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
        let parsed = parse_dir_page_cursor(req.cursor.as_ref())?;
        let (gw_req_cursor, start, gw_req_limit) = match parsed {
            DirPageCursor::GatewayPage { gw_cursor } => (gw_cursor, 0, limit),
            DirPageCursor::PageSlice { offset, gw_limit, gw_cursor } => {
                (gw_cursor, offset, gw_limit.max(offset.saturating_add(limit)).min(cap as usize))
            }
        };
        let mut params = Map::new();
        params.insert("department".to_string(), json!(req.department_id.as_str()));
        params.insert("limit".to_string(), json!(gw_req_limit));
        if let Some(cur) = gw_req_cursor.as_deref() {
            params.insert("cursor".to_string(), json!(cur));
        }
        let page: GwOrgDepartment = self.gw_scoped("org.department", Value::Object(params), Some("org.read")).await?;
        let tenant_key = self.classify_tenant(&identity).tenant_key;
        let mut all = Vec::new();
        {
            let mut book = self.name_book.lock().await;
            for p in &page.members {
                if let Some(rec) = map::org_person_record(p, tenant_key.as_ref()) {
                    if tenant_key.is_some() && rec.tenant_key != tenant_key {
                        continue;
                    }
                    if let Some(name) = rec.principal.display_name.as_deref() {
                        book.record(rec.principal.id.as_str(), name, NameResolutionSource::Directory);
                    }
                    all.push(rec);
                }
            }
        }
        let gw_next = page.cursor.filter(|s| !s.trim().is_empty());
        let (people, next_cursor, has_more) =
            slice_gateway_page(all, start, limit, gw_req_limit, cap as usize, gw_req_cursor.as_deref(), gw_next);
        Ok(OrgPersonPage { people, next_cursor, has_more })
    }

    async fn directory_search_people(&self, req: DirectorySearchReq) -> Result<OrgPersonPage, ChannelError> {
        let identity = self.wait_for_identity().await?;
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
        let page: GwPeopleSearchPage = self
            .gw_scoped("people.search", json!({ "query": req.query.trim(), "limit": limit }), Some("people.read"))
            .await?;
        let tenant_key = self.classify_tenant(&identity).tenant_key;
        let mut people = Vec::new();
        {
            let mut book = self.name_book.lock().await;
            for hit in page.items {
                if people.len() >= limit {
                    break;
                }
                if let Some(rec) = map::org_person_record_from_user(&hit.user, true, tenant_key.as_ref()) {
                    if tenant_key.is_some() && rec.tenant_key != tenant_key {
                        continue;
                    }
                    if let Some(name) = rec.principal.display_name.as_deref() {
                        book.record(rec.principal.id.as_str(), name, NameResolutionSource::Directory);
                    }
                    people.push(rec);
                }
            }
        }
        let next_cursor = page.cursor.filter(|s| !s.trim().is_empty()).map(SyncCursor::from);
        let has_more = next_cursor.is_some();
        Ok(OrgPersonPage { people, next_cursor, has_more })
    }
}

/// Builds the `changes.subscribe` `kinds` array strictly from granted credential scopes and
/// negotiated gateway features so `openlark-gateway` never rejects the subscription with `scope`.
fn subscribe_change_kinds(st: &LinkState) -> Vec<&'static str> {
    if !st.has_scope("messages.read") {
        return Vec::new();
    }
    let mut kinds = vec!["message"];
    if st.has_feature("im.v1") && st.has_scope("chats.read") {
        kinds.push("chat");
    }
    if st.has_feature("reactions_events.v1") || st.has_feature("im.v1") {
        kinds.push("reaction");
    }
    kinds.push("gap");
    kinds
}

fn base_write_policy(st: &LinkState) -> WritePolicy {
    if !st.has_live_hello() {
        // `WritePolicy` has no `Unknown` variant; avoid advertising `Forbidden` before a live
        // gateway `hello` arrives so Hub never persists a transient startup/disconnect as
        // read-only. Capability flags (`can_send`/`can_recall`/`can_react`) still check scopes.
        return WritePolicy::Restricted;
    }
    let any_write = (st.has_feature("im.v1") && st.has_scope("messages.send"))
        || (st.has_feature("recall.v1") && st.has_scope("messages.recall"))
        || (st.has_feature("im.v1") && st.has_scope("reactions.write"));
    if !any_write {
        return WritePolicy::Forbidden;
    }
    match st.write_mode() {
        Some("open") => WritePolicy::Allowed,
        Some("self") | Some("allowlist") | None | Some(_) => WritePolicy::Restricted,
    }
}

enum DirPageCursor {
    GatewayPage { gw_cursor: Option<String> },
    PageSlice { offset: usize, gw_limit: usize, gw_cursor: Option<String> },
}

fn parse_root_offset(cursor: Option<&SyncCursor>) -> Result<usize, ChannelError> {
    let Some(cur) = cursor else { return Ok(0) };
    let Some(raw) = cur.as_str().strip_prefix(DIR_OFFSET_PREFIX) else {
        return Err(ChannelError::invalid_field("cursor", "invalid_cursor"));
    };
    raw.parse::<usize>().map_err(|_| ChannelError::invalid_field("cursor", "invalid_cursor"))
}

fn parse_dir_page_cursor(cursor: Option<&SyncCursor>) -> Result<DirPageCursor, ChannelError> {
    let Some(cur) = cursor else {
        return Ok(DirPageCursor::GatewayPage { gw_cursor: None });
    };
    let s = cur.as_str();
    if let Some(raw) = s.strip_prefix(DIR_GW_PREFIX) {
        if raw.trim().is_empty() {
            return Err(ChannelError::invalid_field("cursor", "invalid_cursor"));
        }
        return Ok(DirPageCursor::GatewayPage { gw_cursor: Some(raw.to_string()) });
    }
    if let Some(rest) = s.strip_prefix(DIR_PAGE_PREFIX) {
        let Some((off_str, after_off)) = rest.split_once(':') else {
            return Err(ChannelError::invalid_field("cursor", "invalid_cursor"));
        };
        let Some((lim_str, gw_raw)) = after_off.split_once(':') else {
            return Err(ChannelError::invalid_field("cursor", "invalid_cursor"));
        };
        let offset = off_str.parse::<usize>().map_err(|_| ChannelError::invalid_field("cursor", "invalid_cursor"))?;
        let gw_limit = lim_str.parse::<usize>().map_err(|_| ChannelError::invalid_field("cursor", "invalid_cursor"))?;
        if gw_limit == 0 {
            return Err(ChannelError::invalid_field("cursor", "invalid_cursor"));
        }
        let gw_cursor = (!gw_raw.trim().is_empty()).then(|| gw_raw.to_string());
        return Ok(DirPageCursor::PageSlice { offset, gw_limit, gw_cursor });
    }
    Err(ChannelError::invalid_field("cursor", "invalid_cursor"))
}

/// Slices a single gateway page to at most `limit` items while preserving both the minimum gateway
/// fetch size (`gw_limit`, so shrinking `req.limit` mid-page never truncates below `offset`) and
/// the gateway's `next` page cursor (`gw_next`) once the final local slice of the page is drained.
fn slice_gateway_page<T: Clone>(
    all: Vec<T>,
    start: usize,
    limit: usize,
    gw_req_limit: usize,
    cap: usize,
    current_gw_cursor: Option<&str>,
    gw_next: Option<String>,
) -> (Vec<T>, Option<SyncCursor>, bool) {
    let end = start.saturating_add(limit).min(all.len());
    let slice = if start < all.len() { all[start..end].to_vec() } else { Vec::new() };
    if end < all.len() {
        let min_fetch = gw_req_limit.max(all.len()).min(cap).max(1);
        let cur = format!("{DIR_PAGE_PREFIX}{end}:{min_fetch}:{}", current_gw_cursor.unwrap_or(""));
        return (slice, Some(SyncCursor::from(cur)), true);
    }
    if let Some(next_gw) = gw_next {
        return (slice, Some(SyncCursor::from(format!("{DIR_GW_PREFIX}{next_gw}"))), true);
    }
    (slice, None, false)
}

fn build_capabilities(
    st: &LinkState,
    _account_mode: AccountMode,
    write_policy: WritePolicy,
    tenant_kind: TenantKind,
    enabled: Option<&HashSet<CapabilityKey>>,
) -> ChannelCapabilities {
    let allowed = |k: CapabilityKey| enabled.is_none_or(|set| set.contains(&k));
    let has = |f: &str, s: &str| st.has_feature(f) && st.has_scope(s);
    let can_send = write_policy != WritePolicy::Forbidden && has("im.v1", "messages.send");
    let can_read_im = has("im.v1", "messages.read");

    let threads = if !allowed(CapabilityKey::Threads) {
        CapabilityState::unavailable(CapabilityGapReason::DisabledByRemotePolicy)
    } else if !st.has_feature("threads.v1") {
        CapabilityState::unavailable(CapabilityGapReason::PlatformUnsupported)
    } else if st.has_scope("messages.read") {
        CapabilityState::available(ThreadSpec {
            model: ThreadModel::SubStream,
            can_start_from_message: can_send,
            can_create_standalone_topic: false,
            supports_broadcast_to_space: false,
            supports_thread_history: true,
        })
    } else {
        CapabilityState::unavailable(CapabilityGapReason::MissingPermission { scope_code: "messages.read".to_string() })
    };

    let reply_quote = if !allowed(CapabilityKey::ReplyQuote) {
        CapabilityState::unavailable(CapabilityGapReason::DisabledByRemotePolicy)
    } else if can_read_im {
        CapabilityState::available(ReplyQuoteSpec {
            supports_inbound_quote: true,
            supports_outbound_quote: can_send,
            supports_quote_inside_thread: has("threads.v1", "messages.read")
                && st.has_feature("outbound_rich.v1")
                && can_send,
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

    let can_read_media = has("media.v1", "messages.read");
    let can_write_media = st.has_feature("media.v1") && can_send;
    let attachments = if !allowed(CapabilityKey::Attachments) {
        CapabilityState::unavailable(CapabilityGapReason::DisabledByRemotePolicy)
    } else if !st.has_feature("media.v1") {
        CapabilityState::unavailable(CapabilityGapReason::PlatformUnsupported)
    } else if can_read_media {
        CapabilityState::available(AttachmentSpec {
            readable_kinds: vec![
                MediaKind::Image,
                MediaKind::File,
                MediaKind::Audio,
                MediaKind::Video,
                MediaKind::Sticker,
            ],
            writable_kinds: if can_write_media { vec![MediaKind::Image, MediaKind::File] } else { Vec::new() },
            supports_embedded_rich_media: true,
            supports_voice_transcript: false,
            max_upload_bytes: Some(DEFAULT_MAX_ATTACHMENT_BYTES),
            max_download_bytes: Some(DEFAULT_MAX_ATTACHMENT_BYTES),
        })
    } else if can_write_media {
        CapabilityState::degraded(
            AttachmentSpec {
                readable_kinds: Vec::new(),
                writable_kinds: vec![MediaKind::Image, MediaKind::File],
                supports_embedded_rich_media: true,
                supports_voice_transcript: false,
                max_upload_bytes: Some(DEFAULT_MAX_ATTACHMENT_BYTES),
                max_download_bytes: Some(DEFAULT_MAX_ATTACHMENT_BYTES),
            },
            CapabilityGapReason::MissingPermission { scope_code: "messages.read".to_string() },
        )
    } else {
        CapabilityState::unavailable(CapabilityGapReason::MissingPermission { scope_code: "messages.read".to_string() })
    };

    let cards = if !allowed(CapabilityKey::Cards) {
        CapabilityState::unavailable(CapabilityGapReason::DisabledByRemotePolicy)
    } else if can_read_im {
        CapabilityState::available(CardSpec {
            can_extract_inbound: true,
            can_send_outbound: false,
            supports_actions: false,
            supports_fields: false,
            supports_footer: false,
            max_actions: None,
        })
    } else {
        CapabilityState::unavailable(CapabilityGapReason::MissingPermission { scope_code: "messages.read".to_string() })
    };

    let edit_write_gap = || {
        if !st.has_feature("edit.v1") {
            CapabilityGapReason::PlatformUnsupported
        } else if !st.has_scope("messages.send") {
            CapabilityGapReason::MissingPermission { scope_code: "messages.send".to_string() }
        } else if write_policy == WritePolicy::Forbidden {
            CapabilityGapReason::DisabledByRemotePolicy
        } else {
            CapabilityGapReason::PlatformUnsupported
        }
    };
    let editing = if !allowed(CapabilityKey::Editing) {
        CapabilityState::unavailable(CapabilityGapReason::DisabledByRemotePolicy)
    } else if can_send && st.has_feature("edit.v1") {
        CapabilityState::available(EditSpec {
            receives_inbound_edits: can_read_im,
            can_edit_text: true,
            can_edit_card: false,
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
            edit_write_gap(),
        )
    } else {
        CapabilityState::unavailable(edit_write_gap())
    };

    let can_recall = write_policy != WritePolicy::Forbidden && has("recall.v1", "messages.recall");
    let recall_gap = || {
        if !st.has_feature("recall.v1") {
            CapabilityGapReason::PlatformUnsupported
        } else if !st.has_scope("messages.recall") {
            CapabilityGapReason::MissingPermission { scope_code: "messages.recall".to_string() }
        } else if write_policy == WritePolicy::Forbidden {
            CapabilityGapReason::DisabledByRemotePolicy
        } else {
            CapabilityGapReason::PlatformUnsupported
        }
    };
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
            recall_gap(),
        )
    } else {
        CapabilityState::unavailable(recall_gap())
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
            supports_forward_expand: false,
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
            receives_membership_events: false,
            cross_app_keys: vec![IdentityKeyKind::UnionId, IdentityKeyKind::Email],
        })
    } else {
        CapabilityState::unavailable(CapabilityGapReason::MissingPermission { scope_code: "chats.read".to_string() })
    };

    let interactivity = if !allowed(CapabilityKey::Interactivity) {
        CapabilityState::unavailable(CapabilityGapReason::DisabledByRemotePolicy)
    } else {
        CapabilityState::unavailable(CapabilityGapReason::ModeUnsupported)
    };
    let signals = CapabilityState::unavailable(CapabilityGapReason::PlatformUnsupported);
    let native_links = CapabilityState::unavailable(CapabilityGapReason::PlatformUnsupported);

    let live_turn = if !allowed(CapabilityKey::LiveTurn) {
        CapabilityState::unavailable(CapabilityGapReason::DisabledByRemotePolicy)
    } else {
        CapabilityState::unavailable(CapabilityGapReason::ModeUnsupported)
    };

    let directory = if !allowed(CapabilityKey::Directory) {
        CapabilityState::unavailable(CapabilityGapReason::DisabledByRemotePolicy)
    } else if tenant_kind != TenantKind::Enterprise || !st.has_feature("org.v1") {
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

fn build_send_rpc(
    target: &OutboundTarget,
    internal_chat_id: &str,
    outbound_rich: bool,
) -> Result<(&'static str, Map<String, Value>), ChannelError> {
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
                params.insert("chat".to_string(), json!(internal_chat_id));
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
                } else if !outbound_rich {
                    return Err(ChannelError::capability_unsupported(
                        CapabilityKey::ReplyQuote,
                        CapabilityGapReason::PlatformUnsupported,
                    ));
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
            params.insert("in_thread".to_string(), json!(true));
            if let Some(reply) = &target.reply_to {
                if !outbound_rich {
                    return Err(ChannelError::capability_unsupported(
                        CapabilityKey::ReplyQuote,
                        CapabilityGapReason::PlatformUnsupported,
                    ));
                }
                let Some(rid) = locator_primary_id(reply) else {
                    return Err(ChannelError::invalid_field("target.reply_to", "invalid_message_locator"));
                };
                params.insert("thread".to_string(), json!(thread_id.as_str()));
                params.insert("reply_to".to_string(), json!(rid));
            } else if outbound_rich {
                params.insert("thread".to_string(), json!(thread_id.as_str()));
            } else {
                params.insert("message".to_string(), json!(thread_id.as_str()));
            }
            Ok(("messages.reply", params))
        }
        ThreadTarget::CreateTopic { .. } => {
            Err(ChannelError::capability_unsupported(CapabilityKey::Threads, CapabilityGapReason::PlatformUnsupported))
        }
    }
}

async fn extract_retry_after_ms(resp: reqwest::Response) -> Option<u64> {
    if let Some(secs) = resp
        .headers()
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
    {
        return Some(secs.saturating_mul(1_000));
    }
    let body: Value = resp.json().await.ok()?;
    body.pointer("/error/data/retry_after_ms").or_else(|| body.pointer("/data/retry_after_ms")).and_then(Value::as_u64)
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

#[derive(Default, Clone, Copy, Debug)]
struct FeederStageTimings {
    space_lookup_ms: u64,
    sender_lookup_ms: u64,
    content_map_ms: u64,
    queue_push_ms: u64,
}

impl FeederStageTimings {
    fn slowest_stage(&self, upstream_before_feeder_ms: i64) -> &'static str {
        let upstream_ms = u64::try_from(upstream_before_feeder_ms.max(0)).unwrap_or(u64::MAX);
        let candidates = [
            ("upstream_before_feeder", upstream_ms),
            ("space_lookup", self.space_lookup_ms),
            ("sender_lookup", self.sender_lookup_ms),
            ("content_map", self.content_map_ms),
            ("queue_push", self.queue_push_ms),
        ];
        candidates.into_iter().max_by_key(|(_, ms)| *ms).map_or("upstream_before_feeder", |(name, _)| name)
    }
}

fn locator_msg_id(loc: &MessageLocator) -> &str {
    loc.source_id
        .as_ref()
        .map(MessageSourceId::as_str)
        .or_else(|| loc.platform_id.as_ref().map(PlatformMessageId::as_str))
        .unwrap_or("-")
}

fn inbound_event_log_meta(event: &InboundEvent) -> Option<(&'static str, String, String)> {
    match event {
        InboundEvent::MessageCreated(m) => {
            Some(("message_created", m.locator.space_id.as_str().to_string(), locator_msg_id(&m.locator).to_string()))
        }
        InboundEvent::MessageEdited(e) => {
            Some(("message_edited", e.target.space_id.as_str().to_string(), locator_msg_id(&e.target).to_string()))
        }
        InboundEvent::MessageDeleted(d) => {
            Some(("message_deleted", d.target.space_id.as_str().to_string(), locator_msg_id(&d.target).to_string()))
        }
        InboundEvent::ReactionChanged(r) => {
            Some(("reaction_changed", r.target.space_id.as_str().to_string(), locator_msg_id(&r.target).to_string()))
        }
        InboundEvent::ReadUpdated(r) => Some(("read_updated", r.space_id.as_str().to_string(), "-".to_string())),
        InboundEvent::PinChanged(p) => {
            Some(("pin_changed", p.target.space_id.as_str().to_string(), locator_msg_id(&p.target).to_string()))
        }
        InboundEvent::SpaceUpdated(s) => Some(("space_updated", s.space_id.as_str().to_string(), "-".to_string())),
        InboundEvent::MembershipChanged(m) => {
            Some(("membership_changed", m.space_id.as_str().to_string(), "-".to_string()))
        }
        InboundEvent::ThreadUpdated(t) => Some(("thread_updated", t.space_id.as_str().to_string(), "-".to_string())),
        InboundEvent::SystemNotice(n) => Some(("system_notice", n.space_id.as_str().to_string(), "-".to_string())),
        InboundEvent::InteractionTriggered(i) => {
            Some(("interaction_triggered", i.space_id.as_str().to_string(), locator_msg_id(&i.target).to_string()))
        }
        InboundEvent::CommandInvoked(c) => Some(("command_invoked", c.space_id.as_str().to_string(), "-".to_string())),
        InboundEvent::Typing(t) => Some(("typing", t.space_id.as_str().to_string(), "-".to_string())),
        InboundEvent::StreamGap(_) | InboundEvent::AuthStateChanged(_) | InboundEvent::CapabilitiesChanged(_) => None,
    }
}

async fn wait_for_stop(stop: &mut watch::Receiver<bool>) {
    let _ = stop.wait_for(|&stopped| stopped).await;
}

enum RealtimeSpaceResolution {
    Ready(String),
    Pending,
}

struct PendingMessageEdit {
    msg_id: String,
    platform_id: Option<PlatformMessageId>,
    edited_at: TimestampMs,
    editor: PrincipalRef,
    actor_origin: ActorOrigin,
    new_content: MessageContent,
    content_map_ms: u64,
}

struct PendingMessageUpsert {
    msg: Box<GwMessage>,
    self_id: String,
    actor_origin: ActorOrigin,
    dedup_key: String,
    content_map_ms: u64,
    enrich_deadline: Instant,
}

enum PendingChatEventKind {
    MessageDelete { msg_id: String, actor_origin: ActorOrigin, reason: DeleteReason },
    SystemNotice { msg: Box<GwMessage>, self_id: String },
    MessageEdit(Box<PendingMessageEdit>),
    MessageUpsert(Box<PendingMessageUpsert>),
    Reaction { msg_id: String, actor: PrincipalRef, actor_origin: ActorOrigin, emoji: EmojiRef, op: ReactionOp },
    SpaceLeft { awaiting_fetch: bool },
    SpaceUpdateAvatar { chat: Box<Chat> },
    SpaceUpsertInline { chat: Box<Chat>, prev_meta: Option<SpaceMetadata>, awaiting_fetch: bool },
    SpaceUpsertRefresh { prev_meta: Option<SpaceMetadata>, observed_version: u64, awaiting_fetch: bool },
}

impl PendingChatEventKind {
    fn set_awaiting_fetch(&mut self, inflight: bool) {
        match self {
            Self::SpaceLeft { awaiting_fetch }
            | Self::SpaceUpsertInline { awaiting_fetch, .. }
            | Self::SpaceUpsertRefresh { awaiting_fetch, .. } => {
                *awaiting_fetch = inflight;
            }
            Self::MessageDelete { .. }
            | Self::SystemNotice { .. }
            | Self::MessageEdit(_)
            | Self::MessageUpsert(_)
            | Self::Reaction { .. }
            | Self::SpaceUpdateAvatar { .. } => {}
        }
    }
}

struct PendingChatEvent {
    kind: PendingChatEventKind,
    occurred_at: TimestampMs,
    feeder_entered_ms: i64,
    staged_at: Instant,
    space_lookup_ms: u64,
}

struct PendingChatBucket {
    events: VecDeque<PendingChatEvent>,
    first_staged_at: Instant,
    fetch_was_inflight: bool,
    next_retry_at: Instant,
    last_gap_emitted_at: Option<Instant>,
    suppressed_drop_earliest_ms: i64,
    suppressed_drop_latest_ms: i64,
}

impl PendingChatBucket {
    fn new(now: Instant, fetch_inflight: bool, retry_cooldown: Duration) -> Self {
        Self {
            events: VecDeque::new(),
            first_staged_at: now,
            fetch_was_inflight: fetch_inflight,
            next_retry_at: now + retry_cooldown,
            last_gap_emitted_at: None,
            suppressed_drop_earliest_ms: i64::MAX,
            suppressed_drop_latest_ms: i64::MIN,
        }
    }

    fn finalize_eviction(
        &mut self,
        chat_id: String,
        mut stats: DropStats,
        now: Instant,
        refresh_interval: Duration,
        reason: &'static str,
    ) -> PendingEviction {
        let emit_gap =
            self.last_gap_emitted_at.is_none_or(|prev| now.saturating_duration_since(prev) >= refresh_interval);
        if emit_gap {
            if self.suppressed_drop_earliest_ms <= self.suppressed_drop_latest_ms {
                stats.earliest_occurred_ms = stats.earliest_occurred_ms.min(self.suppressed_drop_earliest_ms);
                stats.latest_occurred_ms = stats.latest_occurred_ms.max(self.suppressed_drop_latest_ms);
            }
            self.suppressed_drop_earliest_ms = i64::MAX;
            self.suppressed_drop_latest_ms = i64::MIN;
            self.last_gap_emitted_at = Some(now);
        } else if stats.earliest_occurred_ms <= stats.latest_occurred_ms {
            self.suppressed_drop_earliest_ms = self.suppressed_drop_earliest_ms.min(stats.earliest_occurred_ms);
            self.suppressed_drop_latest_ms = self.suppressed_drop_latest_ms.max(stats.latest_occurred_ms);
        }
        stats.into_eviction(chat_id, emit_gap, reason)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct StuckPendingChat {
    chat_id: String,
    depth: usize,
    age_ms: u64,
}

fn format_stuck_pending_summary(stuck: &[StuckPendingChat]) -> String {
    stuck
        .iter()
        .map(|entry| format!("{}(depth={},age_s={})", entry.chat_id, entry.depth, entry.age_ms / 1_000))
        .collect::<Vec<_>>()
        .join(", ")
}

fn maybe_warn_stuck_pending_chats(pending_chats: &mut PendingChatQueue, now: Instant) {
    let stuck = pending_chats.collect_stuck_summary(now, PENDING_CHAT_STUCK_WARN_AGE, PENDING_CHAT_STUCK_WARN_INTERVAL);
    if stuck.is_empty() {
        return;
    }
    let total_stuck_events: usize = stuck.iter().map(|entry| entry.depth).sum();
    let oldest_age_ms = stuck[0].age_ms;
    let summary = format_stuck_pending_summary(&stuck);
    tracing::warn!(
        stuck_chats = stuck.len(),
        total_stuck_events,
        oldest_age_ms,
        chats = %summary,
        "unresolved openlark chats still staged awaiting space id"
    );
}

fn stage_retry_cooldown(fetch_inflight: bool, timeout_remaining: Option<Duration>) -> Duration {
    if fetch_inflight {
        crate::chat_map::SPACE_TIMEOUT_RETRY_TTL
    } else {
        timeout_remaining.unwrap_or(PENDING_CHAT_RETRY_TICK)
    }
}

fn post_inflight_retry_cooldown(timeout_remaining: Option<Duration>) -> Duration {
    timeout_remaining.unwrap_or(crate::chat_map::SPACE_TIMEOUT_RETRY_TTL)
}

struct PendingEviction {
    chat_id: String,
    dropped_count: usize,
    earliest_occurred_ms: i64,
    latest_occurred_ms: i64,
    dedup_keys: Vec<String>,
    emit_gap: bool,
    reason: &'static str,
}

struct DropStats {
    dropped_count: usize,
    earliest_occurred_ms: i64,
    latest_occurred_ms: i64,
    dedup_keys: Vec<String>,
}

impl DropStats {
    fn new() -> Self {
        Self { dropped_count: 0, earliest_occurred_ms: i64::MAX, latest_occurred_ms: i64::MIN, dedup_keys: Vec::new() }
    }

    fn record(&mut self, ev: &PendingChatEvent) {
        self.dropped_count += 1;
        let ts = ev.occurred_at.as_i64();
        if ts > 0 {
            self.earliest_occurred_ms = self.earliest_occurred_ms.min(ts);
            self.latest_occurred_ms = self.latest_occurred_ms.max(ts);
        }
        if let PendingChatEventKind::MessageUpsert(up) = &ev.kind {
            self.dedup_keys.push(up.dedup_key.clone());
        }
    }

    fn into_eviction(self, chat_id: String, emit_gap: bool, reason: &'static str) -> PendingEviction {
        let (earliest_occurred_ms, latest_occurred_ms) = if self.earliest_occurred_ms <= self.latest_occurred_ms {
            (self.earliest_occurred_ms, self.latest_occurred_ms)
        } else {
            (0, 0)
        };
        PendingEviction {
            chat_id,
            dropped_count: self.dropped_count,
            earliest_occurred_ms,
            latest_occurred_ms,
            dedup_keys: self.dedup_keys,
            emit_gap,
            reason,
        }
    }
}

#[derive(Clone, Copy)]
struct PendingChatLimits {
    max_chats: usize,
    max_events_per_chat: usize,
    max_total_events: usize,
    max_hold: Duration,
    gap_refresh_interval: Duration,
}

impl Default for PendingChatLimits {
    fn default() -> Self {
        Self {
            max_chats: PENDING_CHAT_MAX_CHATS,
            max_events_per_chat: PENDING_CHAT_MAX_EVENTS_PER_CHAT,
            max_total_events: PENDING_CHAT_MAX_TOTAL_EVENTS,
            max_hold: PENDING_CHAT_MAX_HOLD,
            gap_refresh_interval: PENDING_CHAT_GAP_REFRESH_INTERVAL,
        }
    }
}

/// Bounded per-chat FIFO staging queue for realtime events awaiting `oc_...` resolution.
struct PendingChatQueue {
    limits: PendingChatLimits,
    buckets: HashMap<String, PendingChatBucket>,
    total_events: usize,
    last_stuck_warn_at: Option<Instant>,
}

impl Default for PendingChatQueue {
    fn default() -> Self {
        Self::with_limits(PendingChatLimits::default())
    }
}

impl PendingChatQueue {
    fn with_limits(limits: PendingChatLimits) -> Self {
        Self { limits, buckets: HashMap::new(), total_events: 0, last_stuck_warn_at: None }
    }

    fn is_empty(&self) -> bool {
        self.buckets.is_empty()
    }

    fn has_chat(&self, chat_id: &str) -> bool {
        self.buckets.contains_key(chat_id)
    }

    fn chat_ids(&self) -> Vec<String> {
        self.buckets.keys().cloned().collect()
    }

    fn take_chat(&mut self, chat_id: &str) -> Option<VecDeque<PendingChatEvent>> {
        let bucket = self.buckets.remove(chat_id)?;
        self.total_events = self.total_events.saturating_sub(bucket.events.len());
        Some(bucket.events)
    }

    fn pending_space_refresh_version(&self, chat_id: &str) -> Option<u64> {
        let bucket = self.buckets.get(chat_id)?;
        bucket
            .events
            .iter()
            .filter_map(|ev| match ev.kind {
                PendingChatEventKind::SpaceUpsertRefresh { observed_version, .. } => Some(observed_version),
                _ => None,
            })
            .max()
    }

    fn mark_chat_events_awaiting_fetch(&mut self, chat_id: &str) {
        let Some(bucket) = self.buckets.get_mut(chat_id) else {
            return;
        };
        for ev in &mut bucket.events {
            ev.kind.set_awaiting_fetch(true);
        }
    }

    fn drop_failed_chat_events(
        &mut self,
        chat_id: &str,
        current_version: u64,
        has_cached_ext: bool,
        now: Instant,
    ) -> usize {
        let Some(bucket) = self.buckets.get_mut(chat_id) else {
            return 0;
        };
        let before = bucket.events.len();
        bucket.events.retain(|ev| match &ev.kind {
            PendingChatEventKind::SpaceUpsertRefresh { observed_version, awaiting_fetch: true, .. } => {
                current_version > *observed_version
            }
            PendingChatEventKind::SpaceUpsertInline { awaiting_fetch: true, .. }
            | PendingChatEventKind::SpaceLeft { awaiting_fetch: true } => has_cached_ext,
            _ => true,
        });
        let dropped = before.saturating_sub(bucket.events.len());
        self.total_events = self.total_events.saturating_sub(dropped);
        if bucket.events.is_empty() {
            self.buckets.remove(chat_id);
        } else if dropped > 0 {
            bucket.first_staged_at = bucket.events.front().map_or(now, |ev| ev.staged_at);
        }
        dropped
    }

    fn stage(
        &mut self,
        chat_id: &str,
        event: PendingChatEvent,
        now: Instant,
        fetch_inflight: bool,
        retry_cooldown: Duration,
    ) -> Vec<PendingEviction> {
        let mut evictions = Vec::new();
        if !self.buckets.contains_key(chat_id)
            && self.buckets.len() >= self.limits.max_chats
            && let Some(evict_key) = self
                .buckets
                .iter()
                .min_by(|(ka, ba), (kb, bb)| ba.first_staged_at.cmp(&bb.first_staged_at).then_with(|| ka.cmp(kb)))
                .map(|(k, _)| k.clone())
            && let Some(mut bucket) = self.buckets.remove(&evict_key)
        {
            self.total_events = self.total_events.saturating_sub(bucket.events.len());
            let mut stats = DropStats::new();
            for ev in &bucket.events {
                stats.record(ev);
            }
            if stats.dropped_count > 0 {
                evictions.push(bucket.finalize_eviction(
                    evict_key,
                    stats,
                    now,
                    self.limits.gap_refresh_interval,
                    "max_pending_chats",
                ));
            }
        }

        let bucket = self
            .buckets
            .entry(chat_id.to_string())
            .or_insert_with(|| PendingChatBucket::new(now, fetch_inflight, retry_cooldown));
        bucket.fetch_was_inflight |= fetch_inflight;

        if bucket.events.len() >= self.limits.max_events_per_chat
            && let Some(dropped) = bucket.events.pop_front()
        {
            self.total_events = self.total_events.saturating_sub(1);
            bucket.first_staged_at = bucket.events.front().map_or(now, |ev| ev.staged_at);
            let mut stats = DropStats::new();
            stats.record(&dropped);
            evictions.push(bucket.finalize_eviction(
                chat_id.to_string(),
                stats,
                now,
                self.limits.gap_refresh_interval,
                "max_events_per_chat",
            ));
        }

        while self.total_events >= self.limits.max_total_events {
            let Some(victim_key) = self
                .buckets
                .iter()
                .filter(|(_, b)| !b.events.is_empty())
                .max_by(|(ka, ba), (kb, bb)| {
                    ba.events
                        .len()
                        .cmp(&bb.events.len())
                        .then_with(|| bb.first_staged_at.cmp(&ba.first_staged_at))
                        .then_with(|| kb.cmp(ka))
                })
                .map(|(k, _)| k.clone())
            else {
                break;
            };
            if let Some(victim) = self.buckets.get_mut(&victim_key)
                && let Some(dropped) = victim.events.pop_front()
            {
                self.total_events = self.total_events.saturating_sub(1);
                victim.first_staged_at = victim.events.front().map_or(now, |ev| ev.staged_at);
                let mut stats = DropStats::new();
                stats.record(&dropped);
                evictions.push(victim.finalize_eviction(
                    victim_key.clone(),
                    stats,
                    now,
                    self.limits.gap_refresh_interval,
                    "max_total_events",
                ));
                if victim.events.is_empty() && victim_key != chat_id {
                    self.buckets.remove(&victim_key);
                }
            }
        }

        let target = self
            .buckets
            .entry(chat_id.to_string())
            .or_insert_with(|| PendingChatBucket::new(now, fetch_inflight, retry_cooldown));
        target.events.push_back(event);
        self.total_events = self.total_events.saturating_add(1);
        evictions
    }

    fn expire(&mut self, now: Instant) -> Vec<PendingEviction> {
        let max_hold = self.limits.max_hold;
        let gap_refresh_interval = self.limits.gap_refresh_interval;
        let mut evictions = Vec::new();
        let keys: Vec<String> = self.buckets.keys().cloned().collect();
        for chat_id in keys {
            let Some(bucket) = self.buckets.get_mut(&chat_id) else {
                continue;
            };
            let mut stats = DropStats::new();
            while bucket.events.front().is_some_and(|ev| now.saturating_duration_since(ev.staged_at) >= max_hold) {
                if let Some(ev) = bucket.events.pop_front() {
                    self.total_events = self.total_events.saturating_sub(1);
                    stats.record(&ev);
                }
            }
            if stats.dropped_count > 0 {
                bucket.first_staged_at = bucket.events.front().map_or(now, |ev| ev.staged_at);
                evictions.push(bucket.finalize_eviction(chat_id, stats, now, gap_refresh_interval, "max_hold_expired"));
            }
        }
        self.buckets.retain(|_, b| !b.events.is_empty());
        evictions
    }

    fn collect_stuck_summary(&mut self, now: Instant, min_age: Duration, interval: Duration) -> Vec<StuckPendingChat> {
        if self.last_stuck_warn_at.is_some_and(|prev| now.saturating_duration_since(prev) < interval) {
            return Vec::new();
        }
        let mut stuck: Vec<StuckPendingChat> = self
            .buckets
            .iter()
            .filter_map(|(chat_id, bucket)| {
                if bucket.events.is_empty() {
                    return None;
                }
                let age = now.saturating_duration_since(bucket.first_staged_at);
                if age <= min_age {
                    return None;
                }
                Some(StuckPendingChat {
                    chat_id: chat_id.clone(),
                    depth: bucket.events.len(),
                    age_ms: u64::try_from(age.as_millis()).unwrap_or(u64::MAX),
                })
            })
            .collect();
        if stuck.is_empty() {
            return stuck;
        }
        stuck.sort_by(|a, b| {
            b.age_ms.cmp(&a.age_ms).then_with(|| b.depth.cmp(&a.depth)).then_with(|| a.chat_id.cmp(&b.chat_id))
        });
        self.last_stuck_warn_at = Some(now);
        stuck
    }
}

struct BgNameLookupGuard {
    name_book: Arc<Mutex<NameBook>>,
    sender_id: String,
    armed: bool,
}

impl BgNameLookupGuard {
    fn new(name_book: Arc<Mutex<NameBook>>, sender_id: String) -> Self {
        Self { name_book, sender_id, armed: true }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for BgNameLookupGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        if let Ok(mut book) = self.name_book.try_lock() {
            book.finish_bg_lookup(&self.sender_id);
        } else if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let name_book = Arc::clone(&self.name_book);
            let sender_id = std::mem::take(&mut self.sender_id);
            handle.spawn(async move {
                name_book.lock().await.finish_bg_lookup(&sender_id);
            });
        }
    }
}

fn is_canonical_chat_space_id(chat: &Chat, ext_id: &str) -> bool {
    map::is_direct_chat(chat) || map::is_open_chat_id(ext_id)
}

fn is_canonical_space_meta(meta: &SpaceMetadata) -> bool {
    meta.kind == SpaceKind::Direct || map::is_open_chat_id(meta.space_id.as_str())
}

fn classify_space_change(prev: Option<&SpaceMetadata>, next: &SpaceMetadata) -> SpaceChangeKind {
    match prev {
        Some(prev) => {
            let name_changed = prev.name != next.name;
            let avatar_changed = prev.avatar_asset_id != next.avatar_asset_id;
            let boundary_changed = prev.external_boundary != next.external_boundary;
            let other_changed = prev.kind != next.kind
                || prev.topic != next.topic
                || prev.member_count != next.member_count
                || prev.bot_member_count != next.bot_member_count
                || prev.human_member_count != next.human_member_count;
            if other_changed {
                SpaceChangeKind::MetadataChanged
            } else if avatar_changed && !name_changed && !boundary_changed {
                SpaceChangeKind::AvatarChanged
            } else if name_changed && !avatar_changed && !boundary_changed {
                SpaceChangeKind::Renamed
            } else if boundary_changed && !name_changed && !avatar_changed {
                SpaceChangeKind::ExternalBoundaryChanged
            } else {
                SpaceChangeKind::MetadataChanged
            }
        }
        None => SpaceChangeKind::MetadataChanged,
    }
}

fn insert_space_cache_locked(
    cache: &mut HashMap<String, SpaceCacheEntry>,
    chat_map: &ChatMapStore,
    internal_id: &str,
    chat: &Chat,
    ext_id: &str,
    now: Instant,
) -> SpaceMetadata {
    let meta = map::space_metadata_with_id(chat, ext_id);
    let ttl = if map::is_direct_chat(chat) || map::is_open_chat_id(ext_id) {
        SPACE_CACHE_TTL
    } else {
        chat_map.oc_miss_retry_ttl()
    };
    if cache.len() >= SPACE_CACHE_MAX_ENTRIES && !cache.contains_key(internal_id) {
        cache.retain(|_, v| now < v.expires_at);
        if cache.len() >= SPACE_CACHE_MAX_ENTRIES
            && let Some(earliest_key) = cache.iter().min_by_key(|(_, v)| v.expires_at).map(|(k, _)| k.clone())
        {
            cache.remove(&earliest_key);
        }
    }
    let version = SPACE_CACHE_VERSION_SEQ.fetch_add(1, Ordering::Relaxed);
    cache.insert(internal_id.to_string(), SpaceCacheEntry { meta: meta.clone(), expires_at: now + ttl, version });
    meta
}

async fn cache_space_meta_into(
    space_cache: &Mutex<HashMap<String, SpaceCacheEntry>>,
    chat_map: &ChatMapStore,
    internal_id: &str,
    chat: &Chat,
    ext_id: &str,
    now: Instant,
) -> SpaceMetadata {
    let mut cache = space_cache.lock().await;
    insert_space_cache_locked(&mut cache, chat_map, internal_id, chat, ext_id, now)
}

/// Records `chat` in `chat_map`, publishes its `space_cache` entry, and (when provided)
/// releases its single-flight `inflight_chats` slot under a single `space_cache` lock
/// acquisition before any disk `persist().await`.
///
/// Lock order: `space_cache` -> `chat_map.state` (leaf) and `inflight_chats` (leaf).
/// Readers that observe a new `chat_map` mapping and then lock `space_cache` are guaranteed
/// to see both the corresponding `SpaceMetadata` and a cleared stale flight slot.
async fn record_and_cache_space_meta_into(
    space_cache: &Mutex<HashMap<String, SpaceCacheEntry>>,
    chat_map: &ChatMapStore,
    internal_id: &str,
    chat: &Chat,
    now: Instant,
    inflight_guard: Option<&mut OwnedInflightGuard<SpaceMetadata>>,
) -> (String, bool, SpaceMetadata) {
    let mut cache = space_cache.lock().await;
    let (ext_id, changed) = chat_map.record_chat(chat, now);
    let meta = insert_space_cache_locked(&mut cache, chat_map, internal_id, chat, &ext_id, now);
    if let Some(guard) = inflight_guard {
        guard.release_slot();
    }
    (ext_id, changed, meta)
}

#[allow(clippy::too_many_arguments)]
async fn run_bg_sender_name_tiers(
    link: &Link,
    name_book: &Mutex<NameBook>,
    space_id: &str,
    sender_id: &str,
    created_ms: i64,
    try_directory: bool,
    try_members: bool,
    try_mentions: bool,
) -> bool {
    if try_directory
        && let Ok(people) = link.call::<People>("people.batch", json!({ "users": [sender_id] })).await
        && let Some(person) = people.people.into_iter().find(|p| p.user.id == sender_id)
        && let Some(name) = map::display(&person.user)
    {
        name_book.lock().await.record(sender_id, &name, NameResolutionSource::Directory);
        return true;
    }

    if try_members {
        for _ in 0..MEMBER_SCAN_MAX_PAGES_PER_ROUND {
            let prog = name_book.lock().await.member_scan_progress(space_id);
            if prog.exhausted {
                break;
            }
            let mut params = Map::new();
            params.insert("chat".to_string(), json!(space_id));
            params.insert("limit".to_string(), json!(NAME_SCAN_PAGE_LIMIT));
            if let Some(cur) = prog.next_cursor {
                params.insert("cursor".to_string(), json!(cur));
            }
            let Ok(page) = link.call::<ChatMembersPage>("chats.members", Value::Object(params)).await else {
                break;
            };
            let mut found = false;
            {
                let mut book = name_book.lock().await;
                for m in &page.items {
                    if let Some(name) = map::display(&m.user) {
                        book.record(&m.user.id, &name, NameResolutionSource::MemberScan);
                        if m.user.id == sender_id {
                            found = true;
                        }
                    }
                }
                book.record_member_scan_page(space_id, page.next_cursor, page.complete.unwrap_or(false));
            }
            if found {
                return true;
            }
        }
    }

    if try_mentions {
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
            let Ok(page) = link.call::<GwHistoryPage>("messages.history", Value::Object(params)).await else {
                break;
            };
            let mut found = false;
            let mut passed_window = false;
            {
                let mut book = name_book.lock().await;
                for item in &page.items {
                    if item.created_ms > to_ms {
                        passed_window = true;
                        continue;
                    }
                    if let Some(name) = map::display(&item.sender) {
                        book.record(&item.sender.id, &name, NameResolutionSource::MessageInline);
                        if item.sender.id == sender_id {
                            found = true;
                        }
                    }
                    for mention in &item.mentions {
                        if let Some(name) = mention.name.as_deref().map(str::trim).filter(|s| !s.is_empty())
                            && !mention.user.is_empty()
                            && !mention.user.eq_ignore_ascii_case("all")
                            && !mention.user.eq_ignore_ascii_case("here")
                        {
                            book.record(&mention.user, name, NameResolutionSource::MentionWindow);
                            if mention.user == sender_id {
                                found = true;
                            }
                        }
                    }
                }
            }
            if found {
                return true;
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

    false
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_pending_event(chat: &str, msg_id: &str, occurred_ms: i64, staged_at: Instant) -> PendingChatEvent {
        PendingChatEvent {
            kind: PendingChatEventKind::MessageUpsert(Box::new(PendingMessageUpsert {
                msg: Box::new(GwMessage {
                    id: msg_id.to_string(),
                    om: None,
                    chat: chat.to_string(),
                    root: None,
                    thread: None,
                    parent: None,
                    sender: Default::default(),
                    created_ms: occurred_ms,
                    edited_ms: None,
                    recalled: false,
                    content: Default::default(),
                    mentions: vec![],
                    from_app: None,
                }),
                self_id: "u_self".to_string(),
                actor_origin: ActorOrigin::Peer,
                dedup_key: format!("{chat}\0{msg_id}"),
                content_map_ms: 0,
                enrich_deadline: staged_at,
            })),
            occurred_at: TimestampMs::new(occurred_ms),
            feeder_entered_ms: occurred_ms,
            staged_at,
            space_lookup_ms: 0,
        }
    }

    #[test]
    fn feeder_stage_timings_picks_slowest_stage() {
        let mut t = FeederStageTimings::default();
        assert_eq!(t.slowest_stage(40_000), "upstream_before_feeder");
        t.space_lookup_ms = 2_000;
        assert_eq!(t.slowest_stage(100), "space_lookup");
        t.sender_lookup_ms = 2_100;
        assert_eq!(t.slowest_stage(100), "sender_lookup");
        t.content_map_ms = 3_000;
        assert_eq!(t.slowest_stage(100), "content_map");
        t.queue_push_ms = 4_000;
        assert_eq!(t.slowest_stage(100), "queue_push");
    }

    #[test]
    fn pending_chat_queue_per_chat_cap_evicts_oldest_and_coalesces_gap() {
        let t0 = Instant::now();
        let mut q = PendingChatQueue::with_limits(PendingChatLimits {
            max_chats: 4,
            max_events_per_chat: 2,
            max_total_events: 10,
            max_hold: Duration::from_secs(60),
            gap_refresh_interval: PENDING_CHAT_GAP_REFRESH_INTERVAL,
        });
        assert!(q.stage("c1", test_pending_event("c1", "m1", 100, t0), t0, true, Duration::from_secs(5)).is_empty());
        assert!(q.stage("c1", test_pending_event("c1", "m2", 200, t0), t0, true, Duration::from_secs(5)).is_empty());

        let ev3 = q.stage("c1", test_pending_event("c1", "m3", 300, t0), t0, true, Duration::from_secs(5));
        assert_eq!(ev3.len(), 1);
        assert_eq!(ev3[0].reason, "max_events_per_chat");
        assert!(ev3[0].emit_gap);
        assert_eq!(ev3[0].dedup_keys, vec!["c1\0m1"]);

        // Second overflow in the same bucket coalesces StreamGap until drained.
        let ev4 = q.stage("c1", test_pending_event("c1", "m4", 400, t0), t0, true, Duration::from_secs(5));
        assert_eq!(ev4.len(), 1);
        assert!(!ev4[0].emit_gap);
        assert_eq!(ev4[0].dedup_keys, vec!["c1\0m2"]);

        let flushed = q.take_chat("c1").unwrap();
        let ids: Vec<String> = flushed
            .into_iter()
            .filter_map(|e| match e.kind {
                PendingChatEventKind::MessageUpsert(u) => Some(u.msg.id),
                _ => None,
            })
            .collect();
        assert_eq!(ids, vec!["m3", "m4"]);
        assert!(q.is_empty());
    }

    #[test]
    fn pending_chat_queue_drops_failed_chat_events_and_preserves_total_count() {
        let t0 = Instant::now();
        let mut q = PendingChatQueue::with_limits(PendingChatLimits {
            max_chats: 4,
            max_events_per_chat: 8,
            max_total_events: 16,
            max_hold: Duration::from_secs(60),
            gap_refresh_interval: PENDING_CHAT_GAP_REFRESH_INTERVAL,
        });
        let mk_refresh = |ver: u64, awaiting_fetch: bool, at_ms: i64| PendingChatEvent {
            kind: PendingChatEventKind::SpaceUpsertRefresh { prev_meta: None, observed_version: ver, awaiting_fetch },
            occurred_at: TimestampMs::new(at_ms),
            feeder_entered_ms: at_ms,
            staged_at: t0,
            space_lookup_ms: 0,
        };
        let mk_left = |awaiting_fetch: bool, at_ms: i64| PendingChatEvent {
            kind: PendingChatEventKind::SpaceLeft { awaiting_fetch },
            occurred_at: TimestampMs::new(at_ms),
            feeder_entered_ms: at_ms,
            staged_at: t0,
            space_lookup_ms: 0,
        };
        let mk_inline = |chat: &str, awaiting_fetch: bool, at_ms: i64| PendingChatEvent {
            kind: PendingChatEventKind::SpaceUpsertInline {
                chat: Box::new(Chat {
                    id: chat.to_string(),
                    oc: None,
                    kind: "group".to_string(),
                    name: Some("No OC".to_string()),
                    external: Some(false),
                    member_count: None,
                    bot_count: None,
                    owner_id: None,
                    avatar_url: None,
                    avatar_key: None,
                    avatar_ref: None,
                }),
                prev_meta: None,
                awaiting_fetch,
            },
            occurred_at: TimestampMs::new(at_ms),
            feeder_entered_ms: at_ms,
            staged_at: t0,
            space_lookup_ms: 0,
        };

        // c1: stale failed refresh + message remain safe when awaiting_fetch == false first,
        // then awaiting_fetch == true drops only the stale refresh and keeps m1.
        q.stage("c1", mk_refresh(4, false, 100), t0, false, Duration::from_secs(5));
        q.stage("c1", test_pending_event("c1", "m1", 200, t0), t0, false, Duration::from_secs(5));
        assert_eq!(q.pending_space_refresh_version("c1"), Some(4));
        assert_eq!(q.drop_failed_chat_events("c1", 4, true, t0), 0);
        q.mark_chat_events_awaiting_fetch("c1");
        assert_eq!(q.drop_failed_chat_events("c1", 4, true, t0), 1);
        assert_eq!(q.pending_space_refresh_version("c1"), None);
        assert_eq!(q.total_events, 1);

        // c2: newer cache version preserves refresh; cold c3/c4 drop on !has_cached_ext, keep when true.
        q.stage("c2", mk_refresh(5, true, 300), t0, true, Duration::from_secs(5));
        assert_eq!(q.pending_space_refresh_version("c2"), Some(5));
        assert_eq!(q.drop_failed_chat_events("c2", 6, true, t0), 0);

        q.stage("c3", mk_left(true, 400), t0, true, Duration::from_secs(5));
        q.stage("c3", mk_inline("c3", true, 500), t0, true, Duration::from_secs(5));
        assert_eq!(q.drop_failed_chat_events("c3", 0, false, t0), 2);
        assert!(!q.has_chat("c3"));

        q.stage("c4", mk_left(true, 600), t0, true, Duration::from_secs(5));
        assert_eq!(q.drop_failed_chat_events("c4", 0, true, t0), 0);
        assert!(q.has_chat("c4"));
        assert_eq!(q.total_events, 3);
    }

    #[test]
    fn pending_chat_queue_global_and_max_chats_and_expiry_bounds() {
        let t0 = Instant::now();
        let mut q = PendingChatQueue::with_limits(PendingChatLimits {
            max_chats: 2,
            max_events_per_chat: 4,
            max_total_events: 4,
            max_hold: Duration::from_secs(10),
            gap_refresh_interval: PENDING_CHAT_GAP_REFRESH_INTERVAL,
        });
        // Largest bucket c1 gets trimmed when global cap is reached, sparing quiet c2.
        q.stage("c1", test_pending_event("c1", "a1", 100, t0), t0, false, Duration::from_secs(5));
        q.stage("c1", test_pending_event("c1", "a2", 200, t0), t0, false, Duration::from_secs(5));
        q.stage("c1", test_pending_event("c1", "a3", 300, t0), t0, false, Duration::from_secs(5));
        q.stage(
            "c2",
            test_pending_event("c2", "b1", 400, t0 + Duration::from_secs(2)),
            t0 + Duration::from_secs(2),
            false,
            Duration::from_secs(5),
        );
        let ev_global = q.stage(
            "c2",
            test_pending_event("c2", "b2", 500, t0 + Duration::from_secs(3)),
            t0 + Duration::from_secs(3),
            false,
            Duration::from_secs(5),
        );
        assert_eq!(ev_global.len(), 1);
        assert_eq!(ev_global[0].chat_id, "c1");
        assert_eq!(ev_global[0].reason, "max_total_events");
        assert_eq!(ev_global[0].dedup_keys, vec!["c1\0a1"]);

        // Adding a 3rd distinct chat evicts oldest bucket c1 with all its dedup keys.
        let ev_chats = q.stage(
            "c3",
            test_pending_event("c3", "c1", 600, t0 + Duration::from_secs(4)),
            t0 + Duration::from_secs(4),
            false,
            Duration::from_secs(5),
        );
        assert_eq!(ev_chats.len(), 1);
        assert_eq!(ev_chats[0].chat_id, "c1");
        assert_eq!(ev_chats[0].reason, "max_pending_chats");
        assert_eq!(ev_chats[0].dedup_keys, vec!["c1\0a2", "c1\0a3"]);
        assert!(!q.has_chat("c1"));

        // Advancing past max_hold for c2 expires only c2's events while retaining newer c3.
        let expired = q.expire(t0 + Duration::from_secs(13));
        assert_eq!(expired.len(), 1);
        assert_eq!(expired[0].chat_id, "c2");
        assert_eq!(expired[0].reason, "max_hold_expired");
        assert_eq!(expired[0].dedup_keys, vec!["c2\0b1", "c2\0b2"]);
        assert!(!q.has_chat("c2"));
        assert!(q.has_chat("c3"));
    }

    #[test]
    fn pending_chat_queue_stuck_summary_filters_age_and_rate_limits_once_per_minute() {
        let t0 = Instant::now();
        let mut q = PendingChatQueue::default();
        q.stage("7300001", test_pending_event("7300001", "m1", 100, t0), t0, true, Duration::from_secs(5));
        q.stage(
            "7300001",
            test_pending_event("7300001", "m2", 200, t0 + Duration::from_secs(5)),
            t0 + Duration::from_secs(5),
            true,
            Duration::from_secs(5),
        );
        q.stage(
            "7300002",
            test_pending_event("7300002", "n1", 300, t0 + Duration::from_secs(15)),
            t0 + Duration::from_secs(15),
            true,
            Duration::from_secs(5),
        );

        // Exactly 30 s is not strictly > 30 s.
        assert!(
            q.collect_stuck_summary(
                t0 + Duration::from_secs(30),
                PENDING_CHAT_STUCK_WARN_AGE,
                PENDING_CHAT_STUCK_WARN_INTERVAL
            )
            .is_empty()
        );

        // At 31 s, only 7300001 (> 30 s) qualifies.
        let warn1 = q.collect_stuck_summary(
            t0 + Duration::from_secs(31),
            PENDING_CHAT_STUCK_WARN_AGE,
            PENDING_CHAT_STUCK_WARN_INTERVAL,
        );
        assert_eq!(warn1, vec![StuckPendingChat { chat_id: "7300001".to_string(), depth: 2, age_ms: 31_000 }]);
        assert_eq!(format_stuck_pending_summary(&warn1), "7300001(depth=2,age_s=31)");

        // Suppressed within the 60 s interval even as 7300002 crosses 30 s.
        assert!(
            q.collect_stuck_summary(
                t0 + Duration::from_secs(90),
                PENDING_CHAT_STUCK_WARN_AGE,
                PENDING_CHAT_STUCK_WARN_INTERVAL
            )
            .is_empty()
        );

        // Emits again once >= 60 s has elapsed since the previous summary, sorted oldest first.
        let warn2 = q.collect_stuck_summary(
            t0 + Duration::from_secs(91),
            PENDING_CHAT_STUCK_WARN_AGE,
            PENDING_CHAT_STUCK_WARN_INTERVAL,
        );
        assert_eq!(
            warn2,
            vec![
                StuckPendingChat { chat_id: "7300001".to_string(), depth: 2, age_ms: 91_000 },
                StuckPendingChat { chat_id: "7300002".to_string(), depth: 1, age_ms: 76_000 },
            ]
        );
        assert_eq!(format_stuck_pending_summary(&warn2), "7300001(depth=2,age_s=91), 7300002(depth=1,age_s=76)");

        // Verify actual tracing::warn! emission contains chat_id, depth, age_s and no message body.
        #[derive(Clone, Default)]
        struct BufWriter(Arc<std::sync::Mutex<Vec<u8>>>);
        impl std::io::Write for BufWriter {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for BufWriter {
            type Writer = Self;
            fn make_writer(&'a self) -> Self::Writer {
                self.clone()
            }
        }
        let writer = BufWriter::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(writer.clone())
            .with_max_level(tracing::Level::WARN)
            .with_ansi(false)
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            maybe_warn_stuck_pending_chats(&mut q, t0 + Duration::from_secs(151));
        });
        let logged = String::from_utf8(writer.0.lock().unwrap().clone()).unwrap();
        assert!(logged.contains("WARN"), "expected WARN log: {logged}");
        assert!(logged.contains("unresolved openlark chats still staged awaiting space id"), "log: {logged}");
        assert!(logged.contains("7300001(depth=2,age_s=151)"), "log: {logged}");
        assert!(logged.contains("7300002(depth=1,age_s=136)"), "log: {logged}");
    }

    #[test]
    fn pending_chat_queue_refreshes_stream_gap_after_interval_preserving_dropped_window() {
        let t0 = Instant::now();
        let mut q = PendingChatQueue::with_limits(PendingChatLimits {
            max_chats: 4,
            max_events_per_chat: 2,
            max_total_events: 16,
            max_hold: Duration::from_secs(120),
            gap_refresh_interval: Duration::from_secs(60),
        });
        assert!(q.stage("c1", test_pending_event("c1", "m1", 100, t0), t0, true, Duration::from_secs(5)).is_empty());
        assert!(q.stage("c1", test_pending_event("c1", "m2", 200, t0), t0, true, Duration::from_secs(5)).is_empty());

        // First overflow at t0 emits initial StreamGap(100..=100).
        let ev1 = q.stage("c1", test_pending_event("c1", "m3", 300, t0), t0, true, Duration::from_secs(5));
        assert_eq!(ev1.len(), 1);
        assert!(ev1[0].emit_gap);
        assert_eq!(ev1[0].earliest_occurred_ms, 100);
        assert_eq!(ev1[0].latest_occurred_ms, 100);

        // Overflows before 60 s coalesce without emitting another StreamGap, preserving [200..=300].
        let ev2 = q.stage(
            "c1",
            test_pending_event("c1", "m4", 400, t0 + Duration::from_secs(20)),
            t0 + Duration::from_secs(20),
            true,
            Duration::from_secs(5),
        );
        assert!(!ev2[0].emit_gap);
        let ev3 = q.stage(
            "c1",
            test_pending_event("c1", "m5", 500, t0 + Duration::from_secs(59)),
            t0 + Duration::from_secs(59),
            true,
            Duration::from_secs(5),
        );
        assert!(!ev3[0].emit_gap);

        // Drop at t0 + 60 s refreshes StreamGap with updated to_ms covering suppressed [200..=400].
        let ev4 = q.stage(
            "c1",
            test_pending_event("c1", "m6", 600, t0 + Duration::from_secs(60)),
            t0 + Duration::from_secs(60),
            true,
            Duration::from_secs(5),
        );
        assert_eq!(ev4.len(), 1);
        assert!(ev4[0].emit_gap);
        assert_eq!(ev4[0].earliest_occurred_ms, 200);
        assert_eq!(ev4[0].latest_occurred_ms, 400);

        // Expiry before +120 s (from last gap at t0+60) coalesces; expiry at t0+185s refreshes StreamGap.
        // m5 was staged at t0+59 -> expires at t0+179 (within 60s of t0+60? Wait: t0+179 - (t0+60) = 119s >= 60s -> emits!).
        // Test sub-60s expire coalescing on a dedicated bucket `c2`:
        let t_c2 = t0 + Duration::from_secs(60);
        assert!(
            q.stage("c2", test_pending_event("c2", "x1", 1_000, t_c2), t_c2, true, Duration::from_secs(5)).is_empty()
        );
        assert!(
            q.stage(
                "c2",
                test_pending_event("c2", "x2", 1_500, t_c2 + Duration::from_secs(5)),
                t_c2 + Duration::from_secs(5),
                true,
                Duration::from_secs(5)
            )
            .is_empty()
        );
        // Add x3 at t_c2 + 10s so max_events_per_chat drops x1 and emits initial gap at t_c2 + 10s.
        let c2_ov = q.stage(
            "c2",
            test_pending_event("c2", "x3", 2_000, t_c2 + Duration::from_secs(10)),
            t_c2 + Duration::from_secs(10),
            true,
            Duration::from_secs(5),
        );
        assert!(c2_ov[0].emit_gap);
        // Add c2's x4 at t_c2 + 75s after x2 expires at t_c2 + 125s? Simpler: expire x2 at t_c2 + 65s with max_hold=120 won't expire until t_c2 + 125.
        // Re-check c1 expiry at t0 + 185s emits refreshed StreamGap for m5(500), m6(600):
        let exp_c1 = q.expire(t0 + Duration::from_secs(185));
        let c1_exp = exp_c1.iter().find(|e| e.chat_id == "c1").unwrap();
        assert_eq!(c1_exp.reason, "max_hold_expired");
        assert!(c1_exp.emit_gap);
        assert_eq!(c1_exp.earliest_occurred_ms, 500);
        assert_eq!(c1_exp.latest_occurred_ms, 600);
    }

    #[test]
    fn retry_cooldown_reuses_original_timeout_expiry() {
        assert_eq!(stage_retry_cooldown(false, Some(Duration::from_secs(1))), Duration::from_secs(1));
        assert_eq!(stage_retry_cooldown(false, None), PENDING_CHAT_RETRY_TICK);
        assert_eq!(stage_retry_cooldown(true, Some(Duration::from_secs(1))), crate::chat_map::SPACE_TIMEOUT_RETRY_TTL);

        assert_eq!(post_inflight_retry_cooldown(Some(Duration::from_secs(7))), Duration::from_secs(7));
        assert_eq!(post_inflight_retry_cooldown(None), crate::chat_map::SPACE_TIMEOUT_RETRY_TTL);
    }

    #[test]
    fn reaction_worker_backlog_overflow_evicts_oldest_and_arms_gap() {
        let mut st = ReactionWorkerState::default();
        let total = FALLBACK_REACTION_BACKLOG_MAX + 5;
        for i in 0..total {
            let mid = format!("{}", 7200000000000010000_u64 + i as u64);
            st.enqueue(DeferredBatchReaction::Fallback {
                msg_id: mid,
                chat: Some("7000000000000000001".to_string()),
                occurred_at: TimestampMs::new(1_730_000_000_000 + i as i64),
            });
        }
        assert_eq!(st.entries.len(), FALLBACK_REACTION_BACKLOG_MAX);
        assert_eq!(st.order.len(), FALLBACK_REACTION_BACKLOG_MAX);
        assert_eq!(st.metrics.dropped_backlog_overflow, 5);
        assert!(!st.entries.contains_key("7200000000000010000"));
        assert!(!st.entries.contains_key("7200000000000010004"));
        assert!(st.entries.contains_key("7200000000000010005"));
        assert!(st.pending_gap_chats.contains("7000000000000000001"));
    }

    #[test]
    fn reaction_worker_per_msg_structured_cap_folds_into_fallback_without_unbounded_growth() {
        let mut st = ReactionWorkerState::default();
        let mid = "7200000000000020001".to_string();
        for i in 0..(FALLBACK_REACTION_STRUCTURED_PER_MSG_MAX + 3) {
            let rx: GwReactionChange = serde_json::from_value(json!({
                "action": "add",
                "emoji": "OK",
                "user": { "id": "ou_peer", "name": "Bob", "kind": "user" },
                "mine": false,
                "auto": false,
                "at_ms": 1_730_000_000_000_i64 + i as i64
            }))
            .unwrap();
            st.enqueue(DeferredBatchReaction::Structured {
                msg_id: mid.clone(),
                chat: Some("7000000000000000001".to_string()),
                delta: Box::new(DeferredStructuredReaction {
                    rx,
                    ch_mine: false,
                    occurred_at: TimestampMs::new(1_730_000_000_000 + i as i64),
                }),
            });
        }
        let entry = st.entries.get(&mid).expect("entry must remain tracked");
        assert_eq!(entry.structured.len(), FALLBACK_REACTION_STRUCTURED_PER_MSG_MAX);
        assert!(entry.needs_fallback, "overflow on structured per-message queue must fold into fallback refresh");
        assert!(entry.folded_from_structured);
    }

    #[test]
    fn reaction_worker_non_decimal_structured_overflow_counts_and_arms_gap() {
        let mut st = ReactionWorkerState::default();
        let mid = "om_non_decimal_overflow".to_string();
        for i in 0..(FALLBACK_REACTION_STRUCTURED_PER_MSG_MAX + 2) {
            let rx: GwReactionChange = serde_json::from_value(json!({
                "action": "add",
                "emoji": format!("E{i}"),
                "user": { "id": "ou_peer", "name": "Bob", "kind": "user" },
                "mine": false,
                "auto": false,
                "at_ms": 1_730_000_000_000_i64 + i as i64
            }))
            .unwrap();
            st.enqueue(DeferredBatchReaction::Structured {
                msg_id: mid.clone(),
                chat: Some("7000000000000000001".to_string()),
                delta: Box::new(DeferredStructuredReaction {
                    rx,
                    ch_mine: false,
                    occurred_at: TimestampMs::new(1_730_000_000_000 + i as i64),
                }),
            });
        }
        let entry = st.entries.get(&mid).expect("non-decimal entry stays tracked");
        assert_eq!(entry.structured.len(), FALLBACK_REACTION_STRUCTURED_PER_MSG_MAX);
        assert!(!entry.needs_fallback);
        assert_eq!(st.metrics.dropped_structured_overflow, 2);
        assert!(st.pending_gap_chats.contains("7000000000000000001"));
    }

    #[test]
    fn reaction_worker_decimal_structured_fold_dropped_without_fallback_counts_and_arms_gap() {
        let mut st = ReactionWorkerState::default();
        let mid = "7200000000000020099".to_string();
        for i in 0..(FALLBACK_REACTION_STRUCTURED_PER_MSG_MAX + 1) {
            let rx: GwReactionChange = serde_json::from_value(json!({
                "action": "add",
                "emoji": "OK",
                "user": { "id": "ou_peer", "name": "Bob", "kind": "user" },
                "mine": false,
                "auto": false,
                "at_ms": 1_730_000_000_000_i64 + i as i64
            }))
            .unwrap();
            st.enqueue(DeferredBatchReaction::Structured {
                msg_id: mid.clone(),
                chat: Some("7000000000000000001".to_string()),
                delta: Box::new(DeferredStructuredReaction {
                    rx,
                    ch_mine: false,
                    occurred_at: TimestampMs::new(1_730_000_000_000 + i as i64),
                }),
            });
        }
        let now = Instant::now();
        let pick = st.pick_next_step(now, Duration::from_secs(10), false);
        assert!(matches!(pick, WorkerPick::StructuredBatch(_)), "remaining structured deltas still run");
        assert_eq!(st.metrics.dropped_structured_overflow, 1);
        assert!(st.pending_gap_chats.contains("7000000000000000001"));
    }

    #[test]
    fn reaction_worker_pending_gap_chats_cap_folds_to_all() {
        let mut st = ReactionWorkerState::default();
        let ts = TimestampMs::new(1_730_000_000_000);
        for i in 0..=REACTION_PENDING_GAP_CHATS_MAX {
            st.arm_gap(Some(format!("{}", 7000000000000010000_u64 + i as u64)), ts);
        }
        assert!(st.pending_gap_all);
        assert!(st.pending_gap_chats.is_empty());
    }

    #[test]
    fn reaction_worker_chat_cooldown_counts_once_per_window() {
        let mut st = ReactionWorkerState::default();
        let t0 = Instant::now();
        st.enqueue(DeferredBatchReaction::Fallback {
            msg_id: "7200000000000030001".to_string(),
            chat: None,
            occurred_at: TimestampMs::new(1_730_000_000_000),
        });
        st.chat_cooldown_until = Some(t0 + Duration::from_secs(5));
        assert!(matches!(st.pick_next_step(t0, Duration::from_secs(10), true), WorkerPick::Idle { .. }));
        assert!(matches!(
            st.pick_next_step(t0 + Duration::from_secs(1), Duration::from_secs(10), true),
            WorkerPick::Idle { .. }
        ));
        assert_eq!(st.metrics.cooldown_deferred, 1);
    }

    #[tokio::test]
    async fn record_and_cache_space_meta_populates_space_cache_and_releases_flight_before_persist() {
        let dir = tempfile::tempdir().unwrap();
        let chat_map = crate::chat_map::ChatMapStore::open(dir.path());
        let space_cache = Mutex::new(HashMap::new());
        let inflight: Arc<InflightMap<SpaceMetadata>> = Arc::new(std::sync::Mutex::new(HashMap::new()));
        let notify = Arc::new(Notify::new());

        let mut guard1 = match acquire_flight_slot_arc(&inflight, "7200999", Some(4), Some(Arc::clone(&notify))) {
            FlightSlotArc::Leader { guard, .. } => guard,
            FlightSlotArc::Waiter(_) | FlightSlotArc::Full => panic!("expected Leader slot"),
        };

        let chat = Chat {
            id: "7200999".to_string(),
            oc: Some("oc_atomic_999".to_string()),
            kind: "group".to_string(),
            name: Some("Atomic Group".to_string()),
            external: Some(false),
            member_count: None,
            bot_count: None,
            owner_id: None,
            avatar_url: None,
            avatar_key: None,
            avatar_ref: None,
        };
        let now = Instant::now();
        let (ext_id, changed, meta) =
            record_and_cache_space_meta_into(&space_cache, &chat_map, "7200999", &chat, now, Some(&mut guard1)).await;

        assert!(changed);
        assert_eq!(ext_id, "oc_atomic_999");
        assert_eq!(meta.space_id.as_str(), "oc_atomic_999");
        assert_eq!(chat_map.lookup_external("7200999", now), InternalLookup::Hit("oc_atomic_999".to_string()));
        {
            let cache = space_cache.lock().await;
            let entry = cache.get("7200999").expect("space_cache entry populated before persist");
            assert_eq!(entry.meta.space_id.as_str(), "oc_atomic_999");
            assert!(entry.version > 0);
        }
        assert!(!inflight.lock().unwrap().contains_key("7200999"), "inflight slot must be released before persist");
        assert!(
            !dir.path().join(crate::chat_map::CHAT_MAP_FILE).exists(),
            "in-memory atomic publication must happen before any disk persist"
        );

        let guard2 = match acquire_flight_slot_arc(&inflight, "7200999", Some(4), Some(Arc::clone(&notify))) {
            FlightSlotArc::Leader { guard, .. } => guard,
            FlightSlotArc::Waiter(_) | FlightSlotArc::Full => {
                panic!("subsequent trigger after release_slot must acquire a fresh Leader slot")
            }
        };

        let notified = notify.notified();
        drop(guard1);
        tokio::time::timeout(Duration::from_secs(1), notified).await.expect("guard1 drop must still fire notify");
        assert!(
            inflight.lock().unwrap().contains_key("7200999"),
            "dropping released guard1 must not clobber guard2's newer flight slot"
        );

        drop(guard2);
        assert!(!inflight.lock().unwrap().contains_key("7200999"));
    }

    fn empty_link_state() -> LinkState {
        LinkState {
            status: LinkStatus::Connecting,
            session: Session::Ok,
            push_connected: None,
            upstream: None,
            identity: None,
            features: Vec::new(),
            scopes: Vec::new(),
            conn: None,
        }
    }

    fn driver_with_link_state(dir: &std::path::Path, st: LinkState) -> OpenLarkDriver {
        let settings = Settings {
            gateway: crate::config::endpoints("ws://127.0.0.1:1").unwrap(),
            gateway_token: zeroize::Zeroizing::new("test-gateway-token-1234567890".to_string()),
            data: dir.to_path_buf(),
            timing: crate::config::Timing::default(),
            enabled_capabilities: None,
        };
        let link = Link::from_state_for_test(&settings, st);
        let (_, stop_rx) = watch::channel(false);
        let (barrier_tx, _) = mpsc::channel(1);
        let (reaction_flush_tx, _) = mpsc::channel(1);
        let idem = Arc::new(Mutex::new(IdemStore::open(&settings.data)));
        let inbound_dedup = Arc::new(Mutex::new(InboundDedupStore::open(&settings.data)));
        let name_book =
            Arc::new(Mutex::new(NameBook::open_with_miss_ttl(&settings.data, settings.timing.sender_miss_ttl)));
        let chat_map = Arc::new(ChatMapStore::open_with_ttls(
            &settings.data,
            crate::chat_map::DIRECT_CACHE_TTL,
            settings.timing.oc_miss_retry,
        ));
        OpenLarkDriver {
            settings,
            link,
            http: reqwest::Client::new(),
            idem,
            inbound_dedup,
            pacer: Arc::new(Mutex::new(AccountPacer::default())),
            name_book,
            bg_name_sem: Arc::new(Semaphore::new(crate::name_book::BG_NAME_CONCURRENCY_MAX)),
            bg_chat_sem: Arc::new(Semaphore::new(BG_CHAT_FETCH_CONCURRENCY_MAX)),
            stop_rx,
            self_org_cache: Arc::new(Mutex::new(None)),
            non_edit_update_timestamp_metrics: NonEditUpdateTimestampMetrics::default(),
            stream_hub: Arc::new(Mutex::new(StreamHub::default())),
            stream_notify: Arc::new(Notify::new()),
            chat_ready_notify: Arc::new(Notify::new()),
            barrier_tx,
            reaction_flush_tx,
            subs: Arc::new(Mutex::new(HashMap::new())),
            sub_seq: AtomicU64::new(1),
            enabled_caps: Arc::new(Mutex::new(None)),
            chat_map,
            space_cache: Arc::new(Mutex::new(HashMap::new())),
            reaction_snapshots: Arc::new(Mutex::new(ReactionSnapshotCache::default())),
            recent_plugin_reactions: Arc::new(Mutex::new(VecDeque::new())),
            reaction_worker_state: Arc::new(std::sync::Mutex::new(ReactionWorkerState::default())),
            reaction_worker_notify: Arc::new(Notify::new()),
            reaction_clock: Arc::new(SystemReactionClock),
            inflight_chats: Arc::new(std::sync::Mutex::new(HashMap::new())),
            inflight_resolves: std::sync::Mutex::new(HashMap::new()),
            started_at_ms: TimestampMs::now_utc(),
        }
    }

    fn test_identity(id: &str) -> Identity {
        Identity {
            user: GwUser { id: id.to_string(), name: Some("Tester".to_string()), ..Default::default() },
            tenant_id: "acme".to_string(),
            tenant_name: Some("Acme".to_string()),
        }
    }

    fn test_gw_conn(write_mode: Option<&str>) -> Arc<crate::gateway::client::GwConn> {
        let hello = crate::gateway::wire::HelloResult {
            protocol: crate::gateway::wire::PROTOCOL.to_string(),
            write_mode: write_mode.map(str::to_string),
            ..Default::default()
        };
        crate::gateway::client::GwConn::dummy_for_test(hello)
    }

    #[tokio::test]
    async fn check_write_guard_returns_retryable_on_empty_link_state() {
        let dir = tempfile::tempdir().unwrap();
        let driver = driver_with_link_state(dir.path(), empty_link_state());
        let Err(err) = driver.check_write_guard(&PrincipalId::from("u_self"), AccountMode::DelegatedUser).await else {
            panic!("expected check_write_guard to return Err on empty LinkState");
        };
        assert_eq!(err.code, ChannelErrorCode::UpstreamUnavailable);
        assert_eq!(err.retry, RetryDirective::Backoff);
        assert_eq!(err.scope, ErrorScope::Connection);
        assert_eq!(err.platform_raw_code.as_deref(), Some("gateway_disconnected"));
    }

    #[tokio::test]
    async fn check_write_guard_returns_retryable_when_disconnected_or_before_hello() {
        let dir = tempfile::tempdir().unwrap();
        let sender = PrincipalId::from("u_self");

        let cases = [
            ("connecting empty", empty_link_state()),
            (
                "connecting with cached read-only scopes",
                LinkState {
                    status: LinkStatus::Connecting,
                    session: Session::Ok,
                    push_connected: None,
                    upstream: None,
                    identity: Some(test_identity("u_self")),
                    features: vec!["im.v1".to_string()],
                    scopes: vec!["chats.read".to_string(), "messages.read".to_string()],
                    conn: None,
                },
            ),
            (
                "connecting with cached write scopes",
                LinkState {
                    status: LinkStatus::Connecting,
                    session: Session::Ok,
                    push_connected: None,
                    upstream: None,
                    identity: Some(test_identity("u_self")),
                    features: vec!["im.v1".to_string()],
                    scopes: vec!["messages.send".to_string()],
                    conn: None,
                },
            ),
            ("down empty", LinkState { status: LinkStatus::Down, ..empty_link_state() }),
            (
                "down with cached read-only scopes",
                LinkState {
                    status: LinkStatus::Down,
                    session: Session::Ok,
                    push_connected: None,
                    upstream: None,
                    identity: Some(test_identity("u_self")),
                    features: vec!["im.v1".to_string()],
                    scopes: vec!["chats.read".to_string(), "messages.read".to_string()],
                    conn: None,
                },
            ),
            (
                "down with cached write scopes",
                LinkState {
                    status: LinkStatus::Down,
                    session: Session::Ok,
                    push_connected: None,
                    upstream: None,
                    identity: Some(test_identity("u_self")),
                    features: vec!["im.v1".to_string()],
                    scopes: vec!["messages.send".to_string()],
                    conn: None,
                },
            ),
            (
                "up without live hello conn",
                LinkState {
                    status: LinkStatus::Up,
                    session: Session::Ok,
                    push_connected: None,
                    upstream: None,
                    identity: Some(test_identity("u_self")),
                    features: vec!["im.v1".to_string()],
                    scopes: vec!["chats.read".to_string()],
                    conn: None,
                },
            ),
        ];

        for (label, st) in cases {
            assert_eq!(base_write_policy(&st), WritePolicy::Restricted, "{label}: base_write_policy");
            let driver = driver_with_link_state(dir.path(), st);
            let Err(err) = driver.check_write_guard(&sender, AccountMode::DelegatedUser).await else {
                panic!("{label}: expected UpstreamUnavailable error");
            };
            assert_eq!(err.code, ChannelErrorCode::UpstreamUnavailable, "{label}: code");
            assert_eq!(err.retry, RetryDirective::Backoff, "{label}: retry");
            assert_eq!(err.scope, ErrorScope::Connection, "{label}: scope");
            assert_eq!(err.platform_raw_code.as_deref(), Some("gateway_disconnected"), "{label}: raw_code");
        }

        // `send_message` against an empty `LinkState` must likewise return a retryable error rather than `-32006`.
        let driver = driver_with_link_state(dir.path(), empty_link_state());
        let Err(send_err) = driver
            .send_message(SendMessageReq {
                idempotency_key: steve_channel_api::IdempotencyKey::new("idem-pre-hello-send"),
                expected_sender: sender.clone(),
                expected_mode: AccountMode::DelegatedUser,
                target: OutboundTarget::main_timeline("chat_1"),
                content: MessageContent::plain("hello"),
                silent: false,
                suppress_link_previews: false,
            })
            .await
        else {
            panic!("expected send_message to reject pre-hello state with UpstreamUnavailable");
        };
        assert_eq!(send_err.code, ChannelErrorCode::UpstreamUnavailable);
        assert_eq!(send_err.retry, RetryDirective::Backoff);

        // `Refused` credential state must report `AuthRevoked` (not `WriteForbidden`) even with empty scopes.
        let refused_driver =
            driver_with_link_state(dir.path(), LinkState { status: LinkStatus::Refused, ..empty_link_state() });
        let Err(refused_err) = refused_driver.check_write_guard(&sender, AccountMode::DelegatedUser).await else {
            panic!("expected AuthRevoked on Refused link state");
        };
        assert_eq!(refused_err.code, ChannelErrorCode::AuthRevoked);
        assert_eq!(refused_err.retry, RetryDirective::Never);
        assert_eq!(refused_err.platform_raw_code.as_deref(), Some("gateway_credential_refused"));
    }

    #[tokio::test]
    async fn check_write_guard_post_hello_enforces_read_only_auth_and_allowed_writes() {
        let dir = tempfile::tempdir().unwrap();
        let sender = PrincipalId::from("u_self");

        // 1. Live hello received, read-only scopes (missing `messages.send` and other write scopes) -> WriteForbidden.
        let read_only = LinkState {
            status: LinkStatus::Up,
            session: Session::Ok,
            push_connected: Some(true),
            upstream: None,
            identity: Some(test_identity("u_self")),
            features: vec!["im.v1".to_string()],
            scopes: vec!["chats.read".to_string(), "messages.read".to_string()],
            conn: Some(test_gw_conn(None)),
        };
        assert_eq!(base_write_policy(&read_only), WritePolicy::Forbidden);
        let ro_driver = driver_with_link_state(dir.path(), read_only);
        let Err(ro_err) = ro_driver.check_write_guard(&sender, AccountMode::DelegatedUser).await else {
            panic!("expected WriteForbidden post-hello without write scopes");
        };
        assert_eq!(ro_err.code, ChannelErrorCode::WriteForbidden);
        assert_eq!(ro_err.code.json_rpc_code(), -32006);
        assert_eq!(ro_err.retry, RetryDirective::Never);

        let Err(ro_send_err) = ro_driver
            .send_message(SendMessageReq {
                idempotency_key: steve_channel_api::IdempotencyKey::new("idem-post-hello-ro"),
                expected_sender: sender.clone(),
                expected_mode: AccountMode::DelegatedUser,
                target: OutboundTarget::main_timeline("chat_1"),
                content: MessageContent::plain("blocked read-only"),
                silent: false,
                suppress_link_previews: false,
            })
            .await
        else {
            panic!("expected send_message to return WriteForbidden on post-hello read-only state");
        };
        assert_eq!(ro_send_err.code, ChannelErrorCode::WriteForbidden);

        // 1b. Post-hello with `messages.recall` (so overall policy is Restricted) but missing `messages.send`
        //     -> passes write guard and fails honestly on missing `messages.send` permission (not WriteForbidden).
        let missing_send_only = LinkState {
            status: LinkStatus::Up,
            session: Session::Ok,
            push_connected: Some(true),
            upstream: None,
            identity: Some(test_identity("u_self")),
            features: vec!["im.v1".to_string(), "recall.v1".to_string()],
            scopes: vec!["chats.read".to_string(), "messages.read".to_string(), "messages.recall".to_string()],
            conn: Some(test_gw_conn(Some("open"))),
        };
        assert_eq!(base_write_policy(&missing_send_only), WritePolicy::Allowed);
        let missing_send_driver = driver_with_link_state(dir.path(), missing_send_only);
        let Err(miss_err) = missing_send_driver
            .send_message(SendMessageReq {
                idempotency_key: steve_channel_api::IdempotencyKey::new("idem-post-hello-miss-send"),
                expected_sender: sender.clone(),
                expected_mode: AccountMode::DelegatedUser,
                target: OutboundTarget::main_timeline("chat_1"),
                content: MessageContent::plain("missing messages.send"),
                silent: false,
                suppress_link_previews: false,
            })
            .await
        else {
            panic!("expected CapabilityUnsupported when messages.send is missing");
        };
        assert_eq!(miss_err.code, ChannelErrorCode::CapabilityUnsupported);

        // 1c. Post-hello read-only even with degraded upstream -> still WriteForbidden (not Transient).
        let read_only_degraded = LinkState {
            status: LinkStatus::Up,
            session: Session::Ok,
            push_connected: Some(false),
            upstream: Some(crate::gateway::wire::GwUpstreamStatus {
                status: "degraded".to_string(),
                reason: Some("push_down".to_string()),
                ..Default::default()
            }),
            identity: Some(test_identity("u_self")),
            features: vec!["im.v1".to_string()],
            scopes: vec!["chats.read".to_string(), "messages.read".to_string()],
            conn: Some(test_gw_conn(None)),
        };
        let ro_deg_driver = driver_with_link_state(dir.path(), read_only_degraded);
        let Err(ro_deg_err) = ro_deg_driver.check_write_guard(&sender, AccountMode::DelegatedUser).await else {
            panic!("expected WriteForbidden on post-hello read-only state even when upstream degraded");
        };
        assert_eq!(ro_deg_err.code, ChannelErrorCode::WriteForbidden);

        // 2. Post-hello expired or locked session (even with empty scopes) -> AuthExpired / SessionLocked, not WriteForbidden.
        let expired_driver = driver_with_link_state(
            dir.path(),
            LinkState {
                status: LinkStatus::Up,
                session: Session::Expired,
                conn: Some(test_gw_conn(None)),
                identity: Some(test_identity("u_self")),
                ..empty_link_state()
            },
        );
        let Err(exp_err) = expired_driver.check_write_guard(&sender, AccountMode::DelegatedUser).await else {
            panic!("expected AuthExpired");
        };
        assert_eq!(exp_err.code, ChannelErrorCode::AuthExpired);

        let locked_driver = driver_with_link_state(
            dir.path(),
            LinkState {
                status: LinkStatus::Up,
                session: Session::Locked,
                conn: Some(test_gw_conn(None)),
                identity: Some(test_identity("u_self")),
                ..empty_link_state()
            },
        );
        let Err(lock_err) = locked_driver.check_write_guard(&sender, AccountMode::DelegatedUser).await else {
            panic!("expected SessionLocked");
        };
        assert_eq!(lock_err.code, ChannelErrorCode::SessionLocked);

        // 3. Post-hello with full send capability and write_mode=open -> Allowed.
        let writable = LinkState {
            status: LinkStatus::Up,
            session: Session::Ok,
            push_connected: Some(true),
            upstream: None,
            identity: Some(test_identity("u_self")),
            features: vec!["im.v1".to_string()],
            scopes: vec!["chats.read".to_string(), "messages.read".to_string(), "messages.send".to_string()],
            conn: Some(test_gw_conn(Some("open"))),
        };
        assert_eq!(base_write_policy(&writable), WritePolicy::Allowed);
        let ok_driver = driver_with_link_state(dir.path(), writable);
        let Ok((id, _, wp)) = ok_driver.check_write_guard(&sender, AccountMode::DelegatedUser).await else {
            panic!("expected check_write_guard to allow post-hello writable state");
        };
        assert_eq!(id.user.id, "u_self");
        assert_eq!(wp, WritePolicy::Allowed);

        // 3b. Post-hello writable with write_mode="self" -> Restricted.
        let writable_restricted = LinkState {
            status: LinkStatus::Up,
            session: Session::Ok,
            push_connected: Some(true),
            upstream: None,
            identity: Some(test_identity("u_self")),
            features: vec!["im.v1".to_string()],
            scopes: vec!["chats.read".to_string(), "messages.read".to_string(), "messages.send".to_string()],
            conn: Some(test_gw_conn(Some("self"))),
        };
        assert_eq!(base_write_policy(&writable_restricted), WritePolicy::Restricted);
        let restr_driver = driver_with_link_state(dir.path(), writable_restricted);
        let Ok((_, _, restr_wp)) = restr_driver.check_write_guard(&sender, AccountMode::DelegatedUser).await else {
            panic!("expected check_write_guard to allow post-hello write_mode=self");
        };
        assert_eq!(restr_wp, WritePolicy::Restricted);

        // 3c. Account mismatch fails closed with AccountChanged.
        let Err(acct_err) =
            ok_driver.check_write_guard(&PrincipalId::from("u_other"), AccountMode::DelegatedUser).await
        else {
            panic!("expected AccountChanged for mismatched sender");
        };
        assert_eq!(acct_err.code, ChannelErrorCode::AccountChanged);
    }
}
