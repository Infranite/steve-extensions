//! Plugin-side Bot `LiveTurn` engine: 1000ms leading+trailing Card 2.0 PATCH throttling,
//! per-turn serial delivery queue, `assets/loading.gif` upload caching with fallback,
//! long-answer continuation chunks, failed-card plain-text fallback, graceful shutdown
//! terminalization, approval/human-input/proactive-notify prompts, and first-layer fail-closed
//! callback pre-validation.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::Deserialize;
use serde_json::{Map, Value, json};
use steve_channel_api::{
    ActivityStatus, ChannelError, ChannelErrorCode, CloseTurnReq, DegradationCode, EditReceipt, ErrorScope,
    InteractionAck, InteractionAction, InteractionEvent, InteractionId, MessageLocator, MessageReceipt,
    MessageSourceId, NoticeCode, OpenTurnReq, OutboundTarget, PlatformMessageId, PrincipalId, PrincipalRef,
    ProactiveNotifyReq, PromptApprovalReq, PromptHumanInputReq, PromptRequestId, RemoteSpaceId, RetryDirective,
    SettleApprovalReq, SettleHumanInputReq, ThreadId, ThreadTarget, TimestampMs, TurnEvent, TurnEventReq, TurnFooter,
    TurnHandle, TurnId, TurnPlanItem, TurnPlanStatus, TurnReceipt, TurnTerminalStatus, TurnUsage, is_valid_opaque_id,
};
use tokio::sync::Mutex;

use crate::cards::{
    self, CONTINUATION_CHUNK_RUNES, CardLocale, LOADING_GIF_BYTES, ToolCardEntry, TurnCardInput, TurnCardStatus,
};
use crate::dedup::gateway_idempotency_key;
use crate::gateway::link::Link;
use crate::map::{self, NotFoundKind};

/// Default Feishu Card 2.0 streaming PATCH throttle interval (`1000ms`, matching `dsh-plugin-lark`).
pub const DEFAULT_STREAM_UPDATE_INTERVAL_MS: u32 = 1_000;

/// Minimum allowed streaming PATCH throttle interval (`100ms`).
pub const MIN_STREAM_UPDATE_INTERVAL_MS: u32 = 100;

/// Maximum time spent terminalizing active live cards during graceful shutdown (`5s`).
pub const SHUTDOWN_TERMINALIZE_TIMEOUT: Duration = Duration::from_secs(5);

/// Callback acknowledgment deadline advertised to Hub (`2500ms`, safely under Feishu's 3s cap).
pub const INTERACTION_ACK_DEADLINE_MS: u32 = 2_500;

/// Maximum settled prompt entries retained for stale-click pre-validation.
const MAX_TRACKED_PROMPTS: usize = 512;

/// Maximum tracked inbound interaction tokens retained in memory.
const MAX_TRACKED_INTERACTIONS: usize = 512;

#[derive(Debug, Clone, PartialEq, Eq)]
enum LoadingKeyState {
    Unchecked,
    Uploaded(String),
    Unavailable,
}

/// First-layer local pre-validation verdict for an inbound `card.action.trigger` event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PrevalidationVerdict {
    /// Callback passed local checks (or belongs to an untracked/general card) — forward to Hub.
    ForwardToHub,
    /// Callback violated local binding or settled state — immediately reject with toast.
    RejectLocally { code: NoticeCode, reason: &'static str },
}

#[derive(Debug, Clone)]
struct TrackedPrompt {
    space_id: RemoteSpaceId,
    requester_id: PrincipalId,
    card_locator: MessageLocator,
    settled: bool,
    recorded_at: Instant,
}

#[derive(Debug, Clone)]
struct TrackedInteraction {
    received_at: Instant,
    deadline_ms: u32,
    expired_override: bool,
}

struct TurnRuntime {
    turn_id: TurnId,
    target: OutboundTarget,
    requester: PrincipalRef,
    card_locator: Option<MessageLocator>,
    thread_id: Option<ThreadId>,
    can_stop: bool,
    locale: CardLocale,
    delivery_disabled: bool,
    status: TurnCardStatus,
    reasoning: String,
    streaming_answer: String,
    committed_answer: Option<String>,
    error: Option<String>,
    tools: Vec<ToolCardEntry>,
    todos: Vec<TurnPlanItem>,
    usage: Option<TurnUsage>,
    footer: Option<TurnFooter>,
    started_at_ms: i64,
    updated_at_ms: i64,
    last_seq: u64,
    last_patch_at: Option<Instant>,
    trailing_scheduled: bool,
    closed: bool,
    delivery_serial: Arc<Mutex<()>>,
}

impl TurnRuntime {
    fn to_card_input(&self, loading_image_key: Option<String>) -> TurnCardInput {
        TurnCardInput {
            turn_id: self.turn_id.clone(),
            locale: self.locale,
            status: self.status,
            process_text: cards::combine_process_text(&self.reasoning, &self.streaming_answer),
            answer: self.committed_answer.clone(),
            error: self.error.clone(),
            tools: self.tools.clone(),
            todos: self.todos.clone(),
            started_at_ms: self.started_at_ms,
            updated_at_ms: self.updated_at_ms,
            usage: self.usage.clone(),
            footer: self.footer.clone(),
            loading_image_key,
            can_stop: self.can_stop && self.status == TurnCardStatus::Running,
        }
    }
}

/// Plugin-side live-turn, interactive prompt, and callback coordinator.
pub struct LiveTurnManager {
    link: Arc<Link>,
    http: reqwest::Client,
    uploads_url: url::Url,
    gateway_token: String,
    stream_interval: Duration,
    loading_key: Mutex<LoadingKeyState>,
    turns: Mutex<HashMap<TurnId, Arc<Mutex<TurnRuntime>>>>,
    prompts: Mutex<HashMap<PromptRequestId, TrackedPrompt>>,
    interactions: Mutex<HashMap<InteractionId, TrackedInteraction>>,
}

impl LiveTurnManager {
    pub fn new(
        link: Arc<Link>,
        http: reqwest::Client,
        uploads_url: url::Url,
        gateway_token: String,
        stream_interval_ms: u32,
    ) -> Arc<Self> {
        let clamped_ms = stream_interval_ms.max(MIN_STREAM_UPDATE_INTERVAL_MS);
        Arc::new(Self {
            link,
            http,
            uploads_url,
            gateway_token,
            stream_interval: Duration::from_millis(u64::from(clamped_ms)),
            loading_key: Mutex::new(LoadingKeyState::Unchecked),
            turns: Mutex::new(HashMap::new()),
            prompts: Mutex::new(HashMap::new()),
            interactions: Mutex::new(HashMap::new()),
        })
    }

    /// Ensures `assets/loading.gif` has been uploaded once per account when `media.v1` is
    /// available, silently falling back to `None` (`standard_icon: loading_outlined`) on error.
    async fn resolve_loading_image_key(&self) -> Option<String> {
        {
            let guard = self.loading_key.lock().await;
            match &*guard {
                LoadingKeyState::Uploaded(key) => return Some(key.clone()),
                LoadingKeyState::Unavailable => return None,
                LoadingKeyState::Unchecked => {}
            }
        }

        let st = self.link.state();
        if !st.has_feature("media.v1") {
            *self.loading_key.lock().await = LoadingKeyState::Unavailable;
            return None;
        }

        let uploaded = self.upload_loading_gif().await;
        let mut guard = self.loading_key.lock().await;
        match uploaded {
            Some(key) => {
                *guard = LoadingKeyState::Uploaded(key.clone());
                Some(key)
            }
            None => {
                *guard = LoadingKeyState::Unavailable;
                None
            }
        }
    }

    async fn upload_loading_gif(&self) -> Option<String> {
        let resp = self
            .http
            .put(self.uploads_url.clone())
            .query(&[("name", "loading.gif")])
            .bearer_auth(&self.gateway_token)
            .header(reqwest::header::CONTENT_TYPE, "image/gif")
            .body(LOADING_GIF_BYTES.to_vec())
            .send()
            .await
            .ok()?;
        if !resp.status().is_success() {
            return None;
        }
        let body: Value = resp.json().await.ok()?;
        body.get("upload_ref")
            .or_else(|| body.get("img_key"))
            .or_else(|| body.get("asset_id"))
            .or_else(|| body.get("ref"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
    }

    /// Opens a Bot live execution card, sending the initial Card 2.0 via gateway (falling back
    /// cleanly to `delivery_disabled = true` if card creation fails).
    pub async fn open_turn(self: &Arc<Self>, req: &OpenTurnReq) -> Result<TurnHandle, ChannelError> {
        req.validate()?;
        let now_ms = TimestampMs::now_utc().as_i64();
        let locale = CardLocale::parse(req.locale.as_deref());
        let loading_key = self.resolve_loading_image_key().await;

        let mut rt = TurnRuntime {
            turn_id: req.turn_id.clone(),
            target: req.target.clone(),
            requester: req.requester.clone(),
            card_locator: None,
            thread_id: match &req.target.thread {
                ThreadTarget::Existing { thread_id } => Some(thread_id.clone()),
                _ => None,
            },
            can_stop: req.can_stop,
            locale,
            delivery_disabled: false,
            status: TurnCardStatus::Running,
            reasoning: String::new(),
            streaming_answer: String::new(),
            committed_answer: None,
            error: None,
            tools: Vec::new(),
            todos: Vec::new(),
            usage: None,
            footer: None,
            started_at_ms: now_ms,
            updated_at_ms: now_ms,
            last_seq: 0,
            last_patch_at: None,
            trailing_scheduled: false,
            closed: false,
            delivery_serial: Arc::new(Mutex::new(())),
        };

        let rendered = cards::render_turn_card_with_meta(&rt.to_card_input(loading_key))?;
        match self.send_card_rpc(&req.target, &rendered.payload, req.idempotency_key.as_str()).await {
            Ok((locator, thread_id)) => {
                rt.card_locator = Some(locator.clone());
                if thread_id.is_some() {
                    rt.thread_id = thread_id.clone();
                }
                rt.last_patch_at = Some(Instant::now());
            }
            Err(err) if is_fatal_turn_open_error(&err) => {
                return Err(err);
            }
            Err(err) => {
                // Card creation failed -> gracefully disable live card delivery; close_turn will
                // execute complete plain-text fallback without dropping the answer.
                tracing::warn!(
                    turn_id = %req.turn_id,
                    "live turn card open failed; switching to terminal plain-text fallback: {err}"
                );
                rt.delivery_disabled = true;
            }
        }

        let handle = TurnHandle {
            turn_id: req.turn_id.clone(),
            locator: rt.card_locator.clone(),
            thread_id: rt.thread_id.clone(),
            started_at: TimestampMs::new(now_ms),
            degradations: if rt.delivery_disabled { vec![DegradationCode::CardDegradedToRichText] } else { Vec::new() },
        };
        self.turns.lock().await.insert(req.turn_id.clone(), Arc::new(Mutex::new(rt)));
        Ok(handle)
    }

    /// Applies one sequenced [`TurnEvent`] and either flushes immediately (structural transition)
    /// or schedules a 1000ms leading+trailing coalesced PATCH (high-frequency stream delta).
    pub async fn push_turn_event(self: &Arc<Self>, req: &TurnEventReq) -> Result<(), ChannelError> {
        let turn_arc = {
            let guard = self.turns.lock().await;
            guard.get(&req.turn_id).cloned()
        };
        let Some(turn_arc) = turn_arc else {
            return Err(ChannelError::simple(
                ChannelErrorCode::MessageNotFound,
                RetryDirective::Never,
                ErrorScope::Operation,
            ));
        };

        let now_ms = TimestampMs::now_utc().as_i64();
        let (should_flush_now, schedule_delay) = {
            let mut rt = turn_arc.lock().await;
            if rt.closed || req.seq <= rt.last_seq {
                return Ok(());
            }
            rt.last_seq = req.seq;
            rt.updated_at_ms = now_ms;

            let structural = apply_turn_event(&mut rt, &req.event, now_ms);
            if rt.delivery_disabled || rt.card_locator.is_none() {
                (false, None)
            } else if structural {
                rt.trailing_scheduled = false;
                (true, None)
            } else {
                let elapsed =
                    rt.last_patch_at.map_or(self.stream_interval, |t| Instant::now().saturating_duration_since(t));
                if elapsed >= self.stream_interval {
                    rt.trailing_scheduled = false;
                    (true, None)
                } else if !rt.trailing_scheduled {
                    rt.trailing_scheduled = true;
                    (false, Some(self.stream_interval.saturating_sub(elapsed)))
                } else {
                    (false, None)
                }
            }
        };

        if should_flush_now {
            self.flush_turn_snapshot(&turn_arc).await;
        } else if let Some(delay) = schedule_delay {
            let mgr = Arc::clone(self);
            let turn_clone = Arc::clone(&turn_arc);
            tokio::spawn(async move {
                tokio::time::sleep(delay).await;
                let still_pending = {
                    let mut rt = turn_clone.lock().await;
                    if rt.closed || !rt.trailing_scheduled {
                        false
                    } else {
                        rt.trailing_scheduled = false;
                        true
                    }
                };
                if still_pending {
                    mgr.flush_turn_snapshot(&turn_clone).await;
                }
            });
        }
        Ok(())
    }

    /// Finalizes a live turn: folds `execution_panel`, removes `turn_stop`, delivers any long-answer
    /// continuation chunks (or full plain-text fallback when card open failed), and returns the
    /// complete [`TurnReceipt`].
    pub async fn close_turn(self: &Arc<Self>, req: &CloseTurnReq) -> Result<TurnReceipt, ChannelError> {
        let turn_arc = {
            let mut guard = self.turns.lock().await;
            guard.remove(&req.turn_id)
        };
        let Some(turn_arc) = turn_arc else {
            return Err(ChannelError::simple(
                ChannelErrorCode::MessageNotFound,
                RetryDirective::Never,
                ErrorScope::Operation,
            ));
        };

        let serial = {
            let mut rt = turn_arc.lock().await;
            rt.closed = true;
            rt.trailing_scheduled = false;
            Arc::clone(&rt.delivery_serial)
        };
        let _serial_guard = serial.lock().await;

        let now_ms = TimestampMs::now_utc().as_i64();
        let loading_key = self.resolve_loading_image_key().await;

        let (card_input, card_locator, target, thread_id, delivery_disabled, full_answer, locale) = {
            let mut rt = turn_arc.lock().await;
            rt.status = TurnCardStatus::from(req.status);
            rt.can_stop = false;
            rt.updated_at_ms = now_ms;
            if let Some(md) = req.final_markdown.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                rt.committed_answer = Some(md.to_string());
                rt.streaming_answer.clear();
            }
            if let Some(err) = req.error.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                rt.error = Some(err.to_string());
            }
            if let Some(usage) = &req.usage {
                rt.usage = Some(usage.clone());
            }
            if let Some(footer) = &req.footer {
                rt.footer = Some(footer.clone());
            }
            // Mark any still-running tools as finished according to terminal status.
            let terminal_tool_status = if req.status == TurnTerminalStatus::Completed {
                ActivityStatus::Succeeded
            } else {
                ActivityStatus::Failed
            };
            for tool in &mut rt.tools {
                if tool.status == ActivityStatus::Running {
                    tool.status = terminal_tool_status;
                    tool.finished_at_ms = Some(now_ms);
                }
            }
            if req.status != TurnTerminalStatus::Completed {
                for todo in &mut rt.todos {
                    if todo.status == TurnPlanStatus::InProgress {
                        todo.status = TurnPlanStatus::Pending;
                    }
                }
            }

            let full = rt.committed_answer.clone().or_else(|| rt.error.clone()).unwrap_or_default();
            (
                rt.to_card_input(loading_key),
                rt.card_locator.clone(),
                rt.target.clone(),
                rt.thread_id.clone(),
                rt.delivery_disabled,
                full,
                rt.locale,
            )
        };

        let mut degradations = Vec::new();
        let mut primary_locator = card_locator.clone();
        let mut continuation_locators = Vec::new();
        let mut answer_truncated_in_card = false;
        let mut effective_thread = thread_id.clone();

        if let Some(loc) = card_locator.as_ref().filter(|_| !delivery_disabled) {
            let rendered = cards::render_turn_card_with_meta(&card_input)?;
            answer_truncated_in_card = rendered.answer_truncated;
            if let Err(err) = self.patch_card_rpc(loc, &rendered.payload).await {
                tracing::warn!(
                    turn_id = %req.turn_id,
                    "final live card PATCH failed; sending plain-text fallback: {err}"
                );
                degradations.push(DegradationCode::CardDegradedToRichText);
                degradations.push(DegradationCode::RichTextDegradedToPlain);
                if !full_answer.trim().is_empty() {
                    let chunks = cards::split_continuation_chunks(&full_answer, None, CONTINUATION_CHUNK_RUNES);
                    for (idx, chunk) in chunks.into_iter().enumerate() {
                        let idem = format!("{}:pfb{}", req.idempotency_key.as_str(), idx + 1);
                        let (fb_loc, _) = self.send_plain_text_rpc(&target, &chunk, &idem).await?;
                        continuation_locators.push(fb_loc);
                    }
                }
            } else if answer_truncated_in_card && !full_answer.trim().is_empty() {
                // Deliver complete untruncated continuation chunks in the same thread/reply anchor.
                let header = cards::continuation_header(locale);
                let chunks = cards::split_continuation_chunks(&full_answer, Some(header), CONTINUATION_CHUNK_RUNES);
                let cont_target = match &effective_thread {
                    Some(tid) => OutboundTarget {
                        space_id: target.space_id.clone(),
                        thread: ThreadTarget::Existing { thread_id: tid.clone() },
                        reply_to: target.reply_to.clone(),
                        broadcast_to_space: false,
                    },
                    None => target.clone(),
                };
                for (idx, chunk) in chunks.into_iter().enumerate() {
                    let idem = format!("{}:cont{}", req.idempotency_key.as_str(), idx + 1);
                    let (c_loc, _) = self.send_plain_text_rpc(&cont_target, &chunk, &idem).await?;
                    continuation_locators.push(c_loc);
                }
            }
        } else {
            // Card open failed earlier -> deliver complete answer via plain-text chunks.
            degradations.push(DegradationCode::CardDegradedToRichText);
            degradations.push(DegradationCode::RichTextDegradedToPlain);
            if !full_answer.trim().is_empty() {
                let chunks = cards::split_continuation_chunks(&full_answer, None, CONTINUATION_CHUNK_RUNES);
                for (idx, chunk) in chunks.into_iter().enumerate() {
                    let idem = format!("{}:fb{}", req.idempotency_key.as_str(), idx + 1);
                    let (loc, tid) = self.send_plain_text_rpc(&target, &chunk, &idem).await?;
                    if effective_thread.is_none() && tid.is_some() {
                        effective_thread = tid;
                    }
                    if idx == 0 {
                        primary_locator = Some(loc);
                    } else {
                        continuation_locators.push(loc);
                    }
                }
            }
        }

        Ok(TurnReceipt {
            turn_id: req.turn_id.clone(),
            primary_locator,
            continuation_locators,
            thread_id: effective_thread,
            closed_at: TimestampMs::new(now_ms),
            answer_truncated_in_card,
            degradations,
        })
    }

    /// Graceful shutdown hook (`terminalizeActiveTurnsForShutdown`): flips every still-active turn
    /// card to `Cancelled` (folding `execution_panel`, removing `turn_stop`, failing running tools)
    /// within [`SHUTDOWN_TERMINALIZE_TIMEOUT`] so no spinning ghost cards remain after restart.
    pub async fn terminalize_all_for_shutdown(self: &Arc<Self>) -> usize {
        let active: Vec<Arc<Mutex<TurnRuntime>>> = {
            let mut guard = self.turns.lock().await;
            guard.drain().map(|(_, v)| v).collect()
        };
        if active.is_empty() {
            return 0;
        }
        let count = active.len();
        let now_ms = TimestampMs::now_utc().as_i64();
        let work = async {
            for turn_arc in active {
                let serial = {
                    let mut rt = turn_arc.lock().await;
                    rt.closed = true;
                    rt.trailing_scheduled = false;
                    rt.status = TurnCardStatus::Cancelled;
                    rt.can_stop = false;
                    rt.updated_at_ms = now_ms;
                    for tool in &mut rt.tools {
                        if tool.status == ActivityStatus::Running {
                            tool.status = ActivityStatus::Failed;
                            tool.finished_at_ms = Some(now_ms);
                        }
                    }
                    for todo in &mut rt.todos {
                        if todo.status == TurnPlanStatus::InProgress {
                            todo.status = TurnPlanStatus::Pending;
                        }
                    }
                    Arc::clone(&rt.delivery_serial)
                };
                let _guard = serial.lock().await;
                let (card_input, locator) = {
                    let rt = turn_arc.lock().await;
                    (rt.to_card_input(None), rt.card_locator.clone())
                };
                if let Some(loc) = locator
                    && let Ok(rendered) = cards::render_turn_card_with_meta(&card_input)
                {
                    let _ = self.patch_card_rpc(&loc, &rendered.payload).await;
                }
            }
        };
        let _ = tokio::time::timeout(SHUTDOWN_TERMINALIZE_TIMEOUT, work).await;
        count
    }

    /// Sends a tool-approval Card 2.0 and registers it in the local fail-closed prompt table.
    pub async fn prompt_approval(&self, req: &PromptApprovalReq) -> Result<MessageReceipt, ChannelError> {
        let card = cards::render_approval_card(req)?;
        let (locator, thread_id) = self.send_card_rpc(&req.target, &card, req.idempotency_key.as_str()).await?;
        self.register_prompt(
            req.request_id.clone(),
            TrackedPrompt {
                space_id: req.target.space_id.clone(),
                requester_id: req.requester.id.clone(),
                card_locator: locator.clone(),
                settled: false,
                recorded_at: Instant::now(),
            },
        )
        .await;
        Ok(MessageReceipt {
            locator,
            thread_id,
            sent_at: TimestampMs::now_utc(),
            native_url: None,
            degradations: Vec::new(),
        })
    }

    /// Patches an approval prompt Card 2.0 in-place to its terminal decision card.
    pub async fn settle_approval(&self, req: &SettleApprovalReq) -> Result<EditReceipt, ChannelError> {
        let locale = CardLocale::parse(req.locale.as_deref());
        let card = cards::render_approval_decision_card(req.outcome, &req.tool_name, locale);
        let (edited_at, revision) = self.patch_card_rpc(&req.target, &card).await?;
        if let Some(p) = self.prompts.lock().await.get_mut(&req.request_id) {
            p.settled = true;
        }
        Ok(EditReceipt { locator: req.target.clone(), edited_at, revision, degradations: Vec::new() })
    }

    /// Sends a structured human-input Card 2.0 native `form` and registers it fail-closed.
    pub async fn prompt_human_input(&self, req: &PromptHumanInputReq) -> Result<MessageReceipt, ChannelError> {
        let card = cards::render_human_input_card(req)?;
        let (locator, thread_id) = self.send_card_rpc(&req.target, &card, req.idempotency_key.as_str()).await?;
        self.register_prompt(
            req.request_id.clone(),
            TrackedPrompt {
                space_id: req.target.space_id.clone(),
                requester_id: req.requester.id.clone(),
                card_locator: locator.clone(),
                settled: false,
                recorded_at: Instant::now(),
            },
        )
        .await;
        Ok(MessageReceipt {
            locator,
            thread_id,
            sent_at: TimestampMs::now_utc(),
            native_url: None,
            degradations: Vec::new(),
        })
    }

    /// Patches a human-input Card 2.0 in-place to its terminal outcome card.
    pub async fn settle_human_input(&self, req: &SettleHumanInputReq) -> Result<EditReceipt, ChannelError> {
        let locale = CardLocale::parse(req.locale.as_deref());
        let card = cards::render_human_input_terminal_card(req.outcome, locale);
        let (edited_at, revision) = self.patch_card_rpc(&req.target, &card).await?;
        if let Some(p) = self.prompts.lock().await.get_mut(&req.request_id) {
            p.settled = true;
        }
        Ok(EditReceipt { locator: req.target.clone(), edited_at, revision, degradations: Vec::new() })
    }

    /// Sends a proactive Completion (`blue`) / Attention (`orange`) Card 2.0.
    pub async fn send_proactive_notify(&self, req: &ProactiveNotifyReq) -> Result<MessageReceipt, ChannelError> {
        let card = cards::render_notify_card(req)?;
        let (locator, thread_id) = self.send_card_rpc(&req.target, &card, req.idempotency_key.as_str()).await?;
        Ok(MessageReceipt {
            locator,
            thread_id,
            sent_at: TimestampMs::now_utc(),
            native_url: None,
            degradations: Vec::new(),
        })
    }

    /// First-layer local fail-closed pre-validation of inbound `card.action.trigger` callbacks.
    ///
    /// - Rejects unauthorized bystanders, wrong spaces, mismatched card message IDs, and clicks on
    ///   already-settled tracked prompts locally in <1ms before bothering Hub.
    /// - Registers valid interactions in the callback deadline table for `ack_interaction`.
    pub async fn prevalidate_and_track_interaction(&self, ev: &InteractionEvent) -> PrevalidationVerdict {
        if let Some(Ok(action)) = InteractionAction::from_interaction_event(ev) {
            match action {
                InteractionAction::TurnStop { turn_id } => {
                    if let Some(turn_arc) = self.turns.lock().await.get(&turn_id).cloned() {
                        let rt = turn_arc.lock().await;
                        if rt.closed {
                            return PrevalidationVerdict::RejectLocally {
                                code: NoticeCode::ActionExpired,
                                reason: "turn_closed",
                            };
                        }
                        if rt.target.space_id != ev.space_id {
                            return PrevalidationVerdict::RejectLocally {
                                code: NoticeCode::ActionUnauthorized,
                                reason: "space_mismatch",
                            };
                        }
                        if rt.requester.id != ev.actor.id {
                            return PrevalidationVerdict::RejectLocally {
                                code: NoticeCode::ActionUnauthorized,
                                reason: "actor_mismatch",
                            };
                        }
                        if let Some(ref card_loc) = rt.card_locator
                            && !locators_match(card_loc, &ev.target)
                        {
                            return PrevalidationVerdict::RejectLocally {
                                code: NoticeCode::ActionUnauthorized,
                                reason: "message_mismatch",
                            };
                        }
                    }
                }
                InteractionAction::ApprovalDecide { request_id, .. }
                | InteractionAction::HumanInputSubmit { request_id, .. }
                | InteractionAction::HumanInputCancel { request_id } => {
                    if let Some(prompt) = self.prompts.lock().await.get(&request_id).cloned() {
                        if prompt.settled {
                            return PrevalidationVerdict::RejectLocally {
                                code: NoticeCode::ActionExpired,
                                reason: "prompt_settled",
                            };
                        }
                        if prompt.space_id != ev.space_id {
                            return PrevalidationVerdict::RejectLocally {
                                code: NoticeCode::ActionUnauthorized,
                                reason: "space_mismatch",
                            };
                        }
                        if prompt.requester_id != ev.actor.id {
                            return PrevalidationVerdict::RejectLocally {
                                code: NoticeCode::ActionUnauthorized,
                                reason: "actor_mismatch",
                            };
                        }
                        if !locators_match(&prompt.card_locator, &ev.target) {
                            return PrevalidationVerdict::RejectLocally {
                                code: NoticeCode::ActionUnauthorized,
                                reason: "message_mismatch",
                            };
                        }
                    }
                }
            }
        }

        self.track_interaction(ev.interaction_id.clone(), ev.deadline_ms, false).await;
        PrevalidationVerdict::ForwardToHub
    }

    /// Tracks an expired interaction callback so `ack_interaction` enforces `CallbackDeadlineMissed`.
    pub async fn mark_interaction_expired(&self, id: InteractionId, deadline_ms: u32) {
        self.track_interaction(id, deadline_ms, true).await;
    }

    /// Acknowledges an inbound card callback within its deadline and forwards the ack payload
    /// (`Toast` / `UpdateCard` / `Deferred` / `AcceptedSilent`) to the gateway.
    pub async fn ack_interaction(
        &self,
        interaction_id: &InteractionId,
        ack: InteractionAck,
    ) -> Result<(), ChannelError> {
        let tracked = self.interactions.lock().await.remove(interaction_id);
        if let Some(t) = tracked {
            let elapsed_ms = Instant::now().saturating_duration_since(t.received_at).as_millis() as u64;
            if t.expired_override || elapsed_ms > u64::from(t.deadline_ms) {
                return Err(ChannelError::simple(
                    ChannelErrorCode::CallbackDeadlineMissed,
                    RetryDirective::Never,
                    ErrorScope::Operation,
                ));
            }
        }
        self.send_interaction_ack_rpc(interaction_id, &ack).await
    }

    /// Sends a local rejection toast directly to the gateway when pre-validation fails.
    pub async fn send_local_reject_toast(&self, interaction_id: &InteractionId, code: NoticeCode) {
        let ack = InteractionAck::Toast { code, params: Default::default() };
        let _ = self.send_interaction_ack_rpc(interaction_id, &ack).await;
    }

    async fn send_interaction_ack_rpc(
        &self,
        interaction_id: &InteractionId,
        ack: &InteractionAck,
    ) -> Result<(), ChannelError> {
        let mut params = Map::new();
        params.insert("interaction_id".into(), json!(interaction_id.as_str()));
        match ack {
            InteractionAck::AcceptedSilent => {
                params.insert("kind".into(), json!("silent"));
            }
            InteractionAck::Deferred { loading_code } => {
                params.insert("kind".into(), json!("deferred"));
                params.insert("notice_code".into(), json!(loading_code));
            }
            InteractionAck::Toast { code, params: kv } => {
                params.insert("kind".into(), json!("toast"));
                params.insert("notice_code".into(), json!(code));
                if !kv.is_empty() {
                    params.insert("notice_params".into(), json!(kv));
                }
            }
            InteractionAck::UpdateCard { card } => {
                params.insert("kind".into(), json!("update_card"));
                params.insert("card".into(), cards::render_semantic_card(card));
            }
        }
        if !self.link.state().has_feature("interactions.v1") {
            return Ok(());
        }
        match self.link.call::<Value>("interactions.ack", Value::Object(params)).await {
            Ok(_) => Ok(()),
            Err(err) => Err(map::map_gw_error(err, NotFoundKind::Message)),
        }
    }

    async fn flush_turn_snapshot(&self, turn_arc: &Arc<Mutex<TurnRuntime>>) {
        let serial = {
            let rt = turn_arc.lock().await;
            if rt.closed || rt.delivery_disabled || rt.card_locator.is_none() {
                return;
            }
            Arc::clone(&rt.delivery_serial)
        };
        let _serial_guard = serial.lock().await;

        let loading_key = self.resolve_loading_image_key().await;
        let (card_input, locator) = {
            let mut rt = turn_arc.lock().await;
            if rt.closed || rt.delivery_disabled {
                return;
            }
            let Some(loc) = rt.card_locator.clone() else {
                return;
            };
            rt.last_patch_at = Some(Instant::now());
            (rt.to_card_input(loading_key), loc)
        };

        if let Ok(rendered) = cards::render_turn_card_with_meta(&card_input)
            && let Err(err) = self.patch_card_rpc(&locator, &rendered.payload).await
        {
            tracing::warn!(
                turn_id = %card_input.turn_id,
                "live turn card PATCH failed: {err}"
            );
            if matches!(err.code, ChannelErrorCode::MessageNotFound | ChannelErrorCode::MessageNotEditable) {
                turn_arc.lock().await.delivery_disabled = true;
            }
        }
    }

    async fn send_card_rpc(
        &self,
        target: &OutboundTarget,
        card_payload: &Value,
        idempotency_key: &str,
    ) -> Result<(MessageLocator, Option<ThreadId>), ChannelError> {
        let (method, mut params) = build_target_rpc(target)?;
        params.insert("card".into(), card_payload.clone());
        params.insert("msg_type".into(), json!("interactive"));
        params.insert("idempotency_key".into(), json!(gateway_idempotency_key(idempotency_key)));

        #[derive(Deserialize)]
        struct GwSendRes {
            id: String,
            #[serde(default, alias = "om")]
            platform_id: Option<String>,
            #[serde(default)]
            thread: Option<String>,
        }
        let res: GwSendRes = self
            .link
            .call(method, Value::Object(params))
            .await
            .map_err(|e| map::map_gw_error(e, NotFoundKind::Space))?;
        let thread_id = res.thread.as_deref().filter(|s| is_valid_opaque_id(s)).map(ThreadId::from).or_else(|| {
            match &target.thread {
                ThreadTarget::Existing { thread_id } => Some(thread_id.clone()),
                ThreadTarget::StartFromMessage { locator } => locator_id(locator).map(ThreadId::from),
                _ => None,
            }
        });
        let locator = MessageLocator {
            space_id: target.space_id.clone(),
            source_id: Some(MessageSourceId::from(res.id)),
            platform_id: res.platform_id.as_deref().filter(|s| is_valid_opaque_id(s)).map(PlatformMessageId::from),
        };
        Ok((locator, thread_id))
    }

    async fn patch_card_rpc(
        &self,
        locator: &MessageLocator,
        card_payload: &Value,
    ) -> Result<(TimestampMs, Option<u32>), ChannelError> {
        let Some(msg_id) = locator_id(locator) else {
            return Err(ChannelError::invalid_field("target", "invalid_message_locator"));
        };
        let mut params = Map::new();
        params.insert("message".into(), json!(msg_id));
        params.insert("card".into(), card_payload.clone());
        params.insert("msg_type".into(), json!("interactive"));

        #[derive(Deserialize)]
        struct GwEditRes {
            #[serde(default)]
            edited_ms: Option<i64>,
            #[serde(default)]
            revision: Option<u32>,
        }
        let res: GwEditRes = self
            .link
            .call("messages.edit", Value::Object(params))
            .await
            .map_err(|e| map::map_gw_error(e, NotFoundKind::Message))?;
        Ok((res.edited_ms.map(TimestampMs::new).unwrap_or_else(TimestampMs::now_utc), res.revision))
    }

    async fn send_plain_text_rpc(
        &self,
        target: &OutboundTarget,
        text: &str,
        idempotency_key: &str,
    ) -> Result<(MessageLocator, Option<ThreadId>), ChannelError> {
        let (method, mut params) = build_target_rpc(target)?;
        params.insert("content".into(), json!({ "type": "text", "text": text }));
        params.insert("idempotency_key".into(), json!(gateway_idempotency_key(idempotency_key)));

        #[derive(Deserialize)]
        struct GwSendRes {
            id: String,
            #[serde(default, alias = "om")]
            platform_id: Option<String>,
            #[serde(default)]
            thread: Option<String>,
        }
        let res: GwSendRes = self
            .link
            .call(method, Value::Object(params))
            .await
            .map_err(|e| map::map_gw_error(e, NotFoundKind::Space))?;
        let thread_id = res.thread.as_deref().filter(|s| is_valid_opaque_id(s)).map(ThreadId::from);
        let locator = MessageLocator {
            space_id: target.space_id.clone(),
            source_id: Some(MessageSourceId::from(res.id)),
            platform_id: res.platform_id.as_deref().filter(|s| is_valid_opaque_id(s)).map(PlatformMessageId::from),
        };
        Ok((locator, thread_id))
    }

    async fn register_prompt(&self, id: PromptRequestId, entry: TrackedPrompt) {
        let mut guard = self.prompts.lock().await;
        if guard.len() >= MAX_TRACKED_PROMPTS
            && let Some(oldest) = guard.iter().min_by_key(|(_, v)| v.recorded_at).map(|(k, _)| k.clone())
        {
            guard.remove(&oldest);
        }
        guard.insert(id, entry);
    }

    async fn track_interaction(&self, id: InteractionId, deadline_ms: u32, expired_override: bool) {
        let mut guard = self.interactions.lock().await;
        if guard.len() >= MAX_TRACKED_INTERACTIONS
            && let Some(oldest) = guard.iter().min_by_key(|(_, v)| v.received_at).map(|(k, _)| k.clone())
        {
            guard.remove(&oldest);
        }
        guard.insert(id, TrackedInteraction { received_at: Instant::now(), deadline_ms, expired_override });
    }
}

/// Applies one [`TurnEvent`] to [`TurnRuntime`], returning `true` for structural transitions that
/// bypass the 1000ms delta throttle and flush immediately.
fn apply_turn_event(rt: &mut TurnRuntime, event: &TurnEvent, now_ms: i64) -> bool {
    match event {
        TurnEvent::ReasoningDelta { text } => {
            rt.reasoning.push_str(text);
            false
        }
        TurnEvent::AnswerDelta { text } => {
            rt.streaming_answer.push_str(text);
            false
        }
        TurnEvent::PlanReplaced { items } => {
            rt.todos = items.clone();
            true
        }
        TurnEvent::ActivityStarted { activity_id, category, name, detail } => {
            if let Some(existing) = rt.tools.iter_mut().find(|t| t.id == *activity_id) {
                existing.category = *category;
                existing.name = name.clone();
                existing.detail = detail.clone();
                existing.status = ActivityStatus::Running;
            } else {
                rt.tools.push(ToolCardEntry {
                    id: activity_id.clone(),
                    category: *category,
                    name: name.clone(),
                    detail: detail.clone(),
                    status: ActivityStatus::Running,
                    started_at_ms: now_ms,
                    finished_at_ms: None,
                    duration_ms: None,
                });
            }
            true
        }
        TurnEvent::ActivityUpdated { activity_id, detail } => {
            if let Some(existing) = rt.tools.iter_mut().find(|t| t.id == *activity_id) {
                existing.detail = Some(detail.clone());
            }
            false
        }
        TurnEvent::ActivityFinished { activity_id, status, duration_ms, detail, error } => {
            if let Some(existing) = rt.tools.iter_mut().find(|t| t.id == *activity_id) {
                existing.status = *status;
                existing.finished_at_ms = Some(now_ms);
                existing.duration_ms = *duration_ms;
                if let Some(err) = error.as_deref().filter(|s| !s.trim().is_empty()) {
                    existing.detail = Some(err.to_string());
                } else if let Some(d) = detail.as_deref().filter(|s| !s.trim().is_empty()) {
                    existing.detail = Some(d.to_string());
                }
            }
            true
        }
        TurnEvent::AnswerCommitted { markdown } => {
            rt.committed_answer = Some(markdown.clone());
            rt.streaming_answer.clear();
            true
        }
        TurnEvent::UsageUpdated { usage } => {
            rt.usage = Some(usage.clone());
            false
        }
    }
}

fn is_fatal_turn_open_error(err: &ChannelError) -> bool {
    matches!(
        err.code,
        ChannelErrorCode::AccountChanged
            | ChannelErrorCode::AuthExpired
            | ChannelErrorCode::AuthRevoked
            | ChannelErrorCode::WriteForbidden
            | ChannelErrorCode::TargetForbidden
            | ChannelErrorCode::SpaceNotFound
            | ChannelErrorCode::NotSpaceMember
            | ChannelErrorCode::SpaceArchived
            | ChannelErrorCode::PermissionDenied
            | ChannelErrorCode::InvalidRequest
    )
}

fn locator_id(loc: &MessageLocator) -> Option<&str> {
    loc.source_id
        .as_ref()
        .map(MessageSourceId::as_str)
        .or_else(|| loc.platform_id.as_ref().map(PlatformMessageId::as_str))
        .filter(|s| is_valid_opaque_id(s))
}

fn locators_match(expected: &MessageLocator, actual: &MessageLocator) -> bool {
    if expected.space_id != actual.space_id {
        return false;
    }
    if let (Some(a), Some(b)) = (&expected.platform_id, &actual.platform_id)
        && a == b
    {
        return true;
    }
    if let (Some(a), Some(b)) = (&expected.source_id, &actual.source_id)
        && a == b
    {
        return true;
    }
    if let (Some(a), Some(b)) = (&expected.source_id, &actual.platform_id)
        && a.as_str() == b.as_str()
    {
        return true;
    }
    if let (Some(a), Some(b)) = (&expected.platform_id, &actual.source_id)
        && a.as_str() == b.as_str()
    {
        return true;
    }
    false
}

fn build_target_rpc(target: &OutboundTarget) -> Result<(&'static str, Map<String, Value>), ChannelError> {
    let mut params = Map::new();
    match &target.thread {
        ThreadTarget::MainTimeline => {
            if let Some(reply) = &target.reply_to {
                let Some(mid) = locator_id(reply) else {
                    return Err(ChannelError::invalid_field("target.reply_to", "invalid_message_locator"));
                };
                params.insert("message".into(), json!(mid));
                params.insert("in_thread".into(), json!(false));
                Ok(("messages.reply", params))
            } else {
                params.insert("chat".into(), json!(target.space_id.as_str()));
                Ok(("messages.send", params))
            }
        }
        ThreadTarget::StartFromMessage { locator } => {
            let Some(mid) = locator_id(locator) else {
                return Err(ChannelError::invalid_field("target.thread.locator", "invalid_message_locator"));
            };
            params.insert("in_thread".into(), json!(true));
            if let Some(reply) = &target.reply_to {
                let Some(rid) = locator_id(reply) else {
                    return Err(ChannelError::invalid_field("target.reply_to", "invalid_message_locator"));
                };
                if rid == mid {
                    params.insert("message".into(), json!(mid));
                } else {
                    params.insert("thread".into(), json!(mid));
                    params.insert("reply_to".into(), json!(rid));
                }
            } else {
                params.insert("message".into(), json!(mid));
            }
            Ok(("messages.reply", params))
        }
        ThreadTarget::Existing { thread_id } => {
            params.insert("thread".into(), json!(thread_id.as_str()));
            params.insert("in_thread".into(), json!(true));
            if let Some(reply) = &target.reply_to {
                let Some(rid) = locator_id(reply) else {
                    return Err(ChannelError::invalid_field("target.reply_to", "invalid_message_locator"));
                };
                params.insert("reply_to".into(), json!(rid));
            }
            Ok(("messages.reply", params))
        }
        ThreadTarget::CreateTopic { .. } => Err(ChannelError::capability_unsupported(
            steve_channel_api::CapabilityKey::Threads,
            steve_channel_api::CapabilityGapReason::PlatformUnsupported,
        )),
    }
}
