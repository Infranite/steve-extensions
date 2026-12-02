//! 1:1 Feishu / Lark Card 2.0 renderer ported from the `dsh-plugin-lark` project (`src/cards.ts`,
//! `src/locale.ts`, Apache-2.0).
//!
//! All Feishu Card 2.0 layout, colors, borders, `collapsible_panel` expansion rules,
//! `assets/loading.gif` `custom_icon` (with `loading_outlined` fallback), `ToolCategory` emoji
//! mapping, Markdown heading compaction, 28 KiB binary-search `fit_answer`, long-answer
//! continuation splitting, approval / native-form human-input / proactive notify cards, and
//! localized (`zh-CN` / `en-US`) labels live strictly here in the `openlark` plugin — never in Hub.
//!
//! Zero content redaction: only explicit constant-bounded truncation and platform-markup escaping
//! to keep Feishu Card 2.0 JSON structurally valid.

use serde_json::{Map, Value, json};
use steve_channel_api::{
    ACTION_HUMAN_INPUT_SUBMIT, ActivityStatus, ApprovalDecisionKind, ApprovalOutcome, CardTone, ChannelError,
    ChannelErrorCode, ContentBlock, ErrorScope, HumanInputOutcome, InteractionAction, ProactiveNotifyKind,
    ProactiveNotifyReq, PromptApprovalReq, PromptHumanInputReq, RetryDirective, SemanticCard, ToolCategory, TurnFooter,
    TurnId, TurnPlanItem, TurnPlanStatus, TurnTerminalStatus, TurnUsage,
};

/// Animated loading spinner GIF ported from the `dsh-plugin-lark` project (Apache-2.0, 2,957 bytes).
pub const LOADING_GIF_BYTES: &[u8] = include_bytes!("../assets/loading.gif");

/// Safe Card 2.0 UTF-8 JSON ceiling (28 KiB, leaving headroom under Feishu's 30 KiB hard cap).
pub const MAX_CARD_BYTES: usize = 28 * 1024;
/// Push/chat-list summary preview ceiling.
pub const MAX_SUMMARY_RUNES: usize = 100;
/// Maximum runes rendered inside the live card's primary `answer` section before continuation.
pub const MAX_ANSWER_RUNES: usize = 6_000;
/// Maximum recent tool/activity panels expanded/listed in `execution_panel`.
pub const MAX_VISIBLE_TOOLS: usize = 3;
/// Maximum tool/activity name runes in a nested panel header.
pub const MAX_TOOL_NAME_RUNES: usize = 80;
/// Maximum tool/activity detail runes inside a nested panel.
pub const MAX_TOOL_DETAIL_RUNES: usize = 240;
/// Maximum error runes rendered in the red `error` section.
pub const MAX_ERROR_RUNES: usize = 600;
/// Maximum approval reason runes rendered in an approval prompt card.
pub const MAX_APPROVAL_REASON_RUNES: usize = 1_000;
/// Maximum reasoning/process preview runes kept in `execution_panel`.
pub const MAX_REASONING_RUNES: usize = 1_000;
/// Maximum reasoning/process preview lines kept in `execution_panel`.
pub const MAX_REASONING_LINES: usize = 12;
/// Maximum visible plan/todo entries rendered in the `plan` section.
pub const MAX_VISIBLE_TODOS: usize = 20;
/// Maximum runes per plan/todo entry.
pub const MAX_TODO_RUNES: usize = 240;
/// Maximum characters accepted in a native form multiline free-text input.
pub const HUMAN_INPUT_MAX_CUSTOM_LEN: u32 = 1_000;
/// Maximum characters per continuation / plain-fallback chunk.
pub const CONTINUATION_CHUNK_RUNES: usize = 4_000;

/// Native Card 2.0 form and field names matching `dsh-plugin-lark/src/cards.ts`.
pub const HUMAN_INPUT_FORM_NAME: &str = "human_input_form";
pub const HUMAN_INPUT_SUBMIT_NAME: &str = "human_input_submit";

const PADDING: &str = "16px 16px 16px 16px";
const PANEL_PADDING: &str = "12px 12px 12px 12px";
const PANEL_HEADER_PADDING: &str = "8px 8px 8px 8px";
const SPACING: &str = "12px";
const PANEL_SPACING: &str = "8px";
const PANEL_BG: &str = "bg-white";
const PANEL_BORDER: &str = "blue-100";
const PANEL_RADIUS: &str = "8px";
const PANEL_CHEVRON: &str = "down-small-ccm_outlined";
const PANEL_CHEVRON_SIZE: &str = "16px 16px";
const PANEL_EXPANDED_ANGLE: i32 = -180;
const NO_MARGIN: &str = "0px 0px 0px 0px";

/// Supported edge localization for Feishu Card 2.0 copy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CardLocale {
    #[default]
    ZhCn,
    EnUs,
}

impl CardLocale {
    pub fn parse(raw: Option<&str>) -> Self {
        match raw.map(|s| s.trim().to_ascii_lowercase()) {
            Some(ref s) if s.starts_with("en") => Self::EnUs,
            _ => Self::ZhCn,
        }
    }
}

struct CopyTable {
    execution_title: &'static str,
    running: &'static str,
    completed: &'static str,
    failed: &'static str,
    blocked: &'static str,
    cancelled: &'static str,
    limited: &'static str,
    earlier_tools: &'static str,
    seconds: &'static str,
    context: &'static str,
    input_tokens: &'static str,
    output_tokens: &'static str,
    cache_read_tokens: &'static str,
    cache_write_tokens: &'static str,
    reasoning_tokens: &'static str,
    stop: &'static str,
    approval_title: &'static str,
    approval_summary: &'static str,
    approval_tool: &'static str,
    approval_reason: &'static str,
    approval_rule: &'static str,
    allow_once: &'static str,
    deny: &'static str,
    approved: &'static str,
    rejected: &'static str,
    approval_cancelled: &'static str,
    approval_unavailable: &'static str,
    human_input_title: &'static str,
    human_input_summary: &'static str,
    human_input_safety: &'static str,
    human_input_submit: &'static str,
    human_input_cancel: &'static str,
    human_input_select_placeholder: &'static str,
    human_input_custom_placeholder: &'static str,
    human_input_text_placeholder: &'static str,
    human_input_submitted: &'static str,
    human_input_cancelled: &'static str,
    human_input_timed_out: &'static str,
    human_input_unavailable: &'static str,
    plan_title: &'static str,
    earlier_todos: &'static str,
    notify_completion_title: &'static str,
    notify_attention_title: &'static str,
    continuation_header: &'static str,
}

const COPY_ZH: CopyTable = CopyTable {
    execution_title: "🧠 **执行过程**",
    running: "运行",
    completed: "完成",
    failed: "执行失败",
    blocked: "执行受阻",
    cancelled: "已取消",
    limited: "达到输出上限",
    earlier_tools: "个更早的工具调用已折叠",
    seconds: "s",
    context: "Ctx",
    input_tokens: "In",
    output_tokens: "Out",
    cache_read_tokens: "Hit",
    cache_write_tokens: "Wr",
    reasoning_tokens: "Rsn",
    stop: "停止执行",
    approval_title: "需要你的确认",
    approval_summary: "需要确认",
    approval_tool: "工具",
    approval_reason: "原因",
    approval_rule: "仅授权这一次调用。",
    allow_once: "允许一次",
    deny: "拒绝",
    approved: "已批准",
    rejected: "已拒绝",
    approval_cancelled: "审批已取消",
    approval_unavailable: "审批不可用",
    human_input_title: "需要你的输入",
    human_input_summary: "等待回答",
    human_input_safety: "不要在此输入凭据、密钥、Token 或其他秘密。",
    human_input_submit: "提交回答",
    human_input_cancel: "取消",
    human_input_select_placeholder: "请选择",
    human_input_custom_placeholder: "其他回答（会覆盖已选项）",
    human_input_text_placeholder: "请输入回答",
    human_input_submitted: "回答已接收",
    human_input_cancelled: "问题已取消",
    human_input_timed_out: "问题已超时",
    human_input_unavailable: "问题不可用",
    plan_title: "📋 **计划**",
    earlier_todos: "个更早的计划项已折叠",
    notify_completion_title: "任务完成",
    notify_attention_title: "需要关注",
    continuation_header: "完整答复续写：",
};

const COPY_EN: CopyTable = CopyTable {
    execution_title: "🧠 **Execution**",
    running: "Running",
    completed: "Completed",
    failed: "Execution failed",
    blocked: "Execution blocked",
    cancelled: "Cancelled",
    limited: "Output limit reached",
    earlier_tools: "earlier tool calls folded",
    seconds: "s",
    context: "Ctx",
    input_tokens: "In",
    output_tokens: "Out",
    cache_read_tokens: "Hit",
    cache_write_tokens: "Wr",
    reasoning_tokens: "Rsn",
    stop: "Stop",
    approval_title: "Your confirmation is required",
    approval_summary: "Confirmation required",
    approval_tool: "Tool",
    approval_reason: "Reason",
    approval_rule: "This grants access for this call only.",
    allow_once: "Allow once",
    deny: "Deny",
    approved: "Approved",
    rejected: "Denied",
    approval_cancelled: "Approval cancelled",
    approval_unavailable: "Approval unavailable",
    human_input_title: "Your input is needed",
    human_input_summary: "Waiting for an answer",
    human_input_safety: "Do not enter credentials, keys, tokens, or other secrets.",
    human_input_submit: "Submit answer",
    human_input_cancel: "Cancel",
    human_input_select_placeholder: "Select an option",
    human_input_custom_placeholder: "Other answer (overrides the selection)",
    human_input_text_placeholder: "Enter your answer",
    human_input_submitted: "Answer received",
    human_input_cancelled: "Question cancelled",
    human_input_timed_out: "Question timed out",
    human_input_unavailable: "Question unavailable",
    plan_title: "📋 **Plan**",
    earlier_todos: "earlier plan items folded",
    notify_completion_title: "Task complete",
    notify_attention_title: "Needs attention",
    continuation_header: "Full answer continuation:",
};

fn copy(locale: CardLocale) -> &'static CopyTable {
    match locale {
        CardLocale::ZhCn => &COPY_ZH,
        CardLocale::EnUs => &COPY_EN,
    }
}

/// Lifecycle state of a live execution card.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TurnCardStatus {
    Running,
    Completed,
    Failed,
    Blocked,
    Cancelled,
    Limited,
}

impl From<TurnTerminalStatus> for TurnCardStatus {
    fn from(s: TurnTerminalStatus) -> Self {
        match s {
            TurnTerminalStatus::Completed => Self::Completed,
            TurnTerminalStatus::Failed => Self::Failed,
            TurnTerminalStatus::Blocked => Self::Blocked,
            TurnTerminalStatus::Cancelled => Self::Cancelled,
            TurnTerminalStatus::Limited => Self::Limited,
        }
    }
}

/// One tool or activity row rendered inside `execution_panel`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolCardEntry {
    pub id: String,
    pub category: ToolCategory,
    pub name: String,
    pub detail: Option<String>,
    pub status: ActivityStatus,
    pub started_at_ms: i64,
    pub finished_at_ms: Option<i64>,
    pub duration_ms: Option<u64>,
}

/// Full input state rendered into a Feishu Card 2.0 live execution card.
#[derive(Debug, Clone)]
pub struct TurnCardInput {
    pub turn_id: TurnId,
    pub locale: CardLocale,
    pub status: TurnCardStatus,
    pub process_text: Option<String>,
    pub answer: Option<String>,
    pub error: Option<String>,
    pub tools: Vec<ToolCardEntry>,
    pub todos: Vec<TurnPlanItem>,
    pub started_at_ms: i64,
    pub updated_at_ms: i64,
    pub usage: Option<TurnUsage>,
    pub footer: Option<TurnFooter>,
    pub loading_image_key: Option<String>,
    pub can_stop: bool,
}

/// Output of rendering a live execution card with exact truncation metadata.
#[derive(Debug, Clone)]
pub struct RenderedTurnCard {
    pub payload: Value,
    pub answer_truncated: bool,
}

/// Maps platform-agnostic [`ToolCategory`] to exact `dsh-plugin-lark` emoji symbols.
pub const fn tool_category_emoji(category: ToolCategory) -> &'static str {
    match category {
        ToolCategory::Send => "📤",
        ToolCategory::Shell | ToolCategory::Command => "⌨️",
        ToolCategory::Read => "📖",
        ToolCategory::Write => "📝",
        ToolCategory::Edit => "✏️",
        ToolCategory::Search => "🔎",
        ToolCategory::Web => "🌐",
        ToolCategory::Subtask | ToolCategory::Workflow => "🧩",
        ToolCategory::Goal => "🎯",
        ToolCategory::Compaction | ToolCategory::Retry | ToolCategory::Hook | ToolCategory::Other => "🛠️",
    }
}

/// Merges `reasoning` and `streaming_answer` into the single `execution_panel` preview block
/// (matching `dsh-plugin-lark` `appendProcessText`).
pub fn combine_process_text(reasoning: &str, streaming_answer: &str) -> Option<String> {
    let r = reasoning.trim();
    let a = streaming_answer.trim();
    match (r.is_empty(), a.is_empty()) {
        (true, true) => None,
        (false, true) => Some(r.to_string()),
        (true, false) => Some(a.to_string()),
        (false, false) => Some(format!("{r}\n{a}")),
    }
}

/// Escapes Feishu platform markup (`&`, `<`, `>`) to prevent broken Card 2.0 markup.
pub fn escape_platform_markup(value: &str) -> String {
    value.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;")
}

/// Escapes Markdown control characters in high-trust UI labels/details.
pub fn escape_markdown(value: &str) -> String {
    escape_platform_markup(value).replace('\\', "\\\\").replace('*', "\\*").replace('_', "\\_")
}

/// Neutralizes raw literal `<at ...>` tags in plain text so untrusted text cannot trigger mentions.
pub fn neutralize_raw_at_tags(value: &str) -> String {
    value.replace("<at", "<\u{200b}at").replace("<AT", "<\u{200b}AT").replace("</at>", "</\u{200b}at>")
}

/// Compacts `# .. ######` ATX headings outside fenced code blocks into `**bold**` lines so Feishu
/// Card 2.0 markdown does not blow up font sizes (exact port of `compactMarkdownHeadings`).
pub fn compact_markdown_headings(value: &str) -> String {
    let mut fence: Option<(char, usize)> = None;
    let mut out = Vec::new();

    for line in value.split('\n') {
        let trimmed_lead = line.trim_start_matches(' ');
        let lead_spaces = line.len() - trimmed_lead.len();
        let fence_run = if lead_spaces <= 3 {
            if trimmed_lead.starts_with("```") {
                let count = trimmed_lead.chars().take_while(|&c| c == '`').count();
                Some(('`', count, &trimmed_lead[count..]))
            } else if trimmed_lead.starts_with("~~~") {
                let count = trimmed_lead.chars().take_while(|&c| c == '~').count();
                Some(('~', count, &trimmed_lead[count..]))
            } else {
                None
            }
        } else {
            None
        };

        if let Some((fch, flen)) = fence {
            if let Some((ch, count, rest)) = fence_run
                && ch == fch
                && count >= flen
                && rest.trim().is_empty()
            {
                fence = None;
            }
            out.push(line.to_string());
            continue;
        }

        if let Some((ch, count, _)) = fence_run {
            fence = Some((ch, count));
            out.push(line.to_string());
            continue;
        }

        if lead_spaces <= 3 {
            let hashes = trimmed_lead.chars().take_while(|&c| c == '#').count();
            if (1..=6).contains(&hashes)
                && let Some(rest) = trimmed_lead[hashes..].strip_prefix(' ')
            {
                let content = rest.trim().trim_end_matches('#').trim_end();
                if !content.is_empty() {
                    let prefix = &line[..lead_spaces];
                    if content.starts_with("**") && content.ends_with("**") && content.len() >= 4 {
                        out.push(format!("{prefix}{content}"));
                    } else {
                        out.push(format!("{prefix}**{content}**"));
                    }
                    continue;
                }
            }
        }

        out.push(line.to_string());
    }

    out.join("\n")
}

/// Truncates a string to at most `limit` Unicode scalar values, appending `…` when trimmed.
pub fn truncate_runes(value: &str, limit: usize) -> String {
    let trimmed = value.trim();
    let count = trimmed.chars().count();
    if count <= limit {
        trimmed.to_string()
    } else {
        let mut s: String = trimmed.chars().take(limit).collect();
        s.push('…');
        s
    }
}

/// Keeps the trailing `MAX_REASONING_LINES` lines and `MAX_REASONING_RUNES` runes with leading `…`.
pub fn truncate_reasoning(value: &str) -> String {
    let trimmed = value.trim();
    let lines: Vec<&str> = trimmed.split('\n').collect();
    let start_line = lines.len().saturating_sub(MAX_REASONING_LINES);
    let visible = lines[start_line..].join("\n");
    let runes: Vec<char> = visible.chars().collect();
    let trimmed_lines = lines.len() > MAX_REASONING_LINES;
    let trimmed_runes = runes.len() > MAX_REASONING_RUNES;
    let content =
        if trimmed_runes { runes[runes.len() - MAX_REASONING_RUNES..].iter().collect::<String>() } else { visible };
    if trimmed_lines || trimmed_runes { format!("…{content}") } else { content }
}

/// Renders a live execution Card 2.0 with binary-search 28 KiB fitting (`renderTurnCardWithMeta`).
pub fn render_turn_card_with_meta(input: &TurnCardInput) -> Result<RenderedTurnCard, ChannelError> {
    let answer_rune_len = input.answer.as_deref().map(|a| a.trim().chars().count());
    let mut card = input.clone();
    card.answer = input.answer.as_deref().map(|a| truncate_runes(a, MAX_ANSWER_RUNES));
    card.error = input.error.as_deref().map(|e| truncate_runes(e, MAX_ERROR_RUNES));
    card.process_text = input.process_text.as_deref().map(truncate_reasoning);

    let tools = normalize_tools(&card.tools);
    let payload = build_turn_payload(&card, &tools);
    let truncated_by_runes = answer_rune_len.is_some_and(|n| n > MAX_ANSWER_RUNES);
    if payload_bytes(&payload) <= MAX_CARD_BYTES {
        return Ok(RenderedTurnCard { payload, answer_truncated: truncated_by_runes });
    }

    // Binary search maximum answer prefix fitting within `MAX_CARD_BYTES` (28 KiB).
    let answer_chars: Vec<char> = card.answer.as_deref().unwrap_or("").chars().collect();
    let mut base_card = card.clone();
    base_card.answer = Some(String::new());
    let mut fitted = build_turn_payload(&base_card, &tools);
    if payload_bytes(&fitted) > MAX_CARD_BYTES {
        return Err(ChannelError::simple(
            ChannelErrorCode::ContentTooLarge,
            RetryDirective::Never,
            ErrorScope::Operation,
        ));
    }

    let mut low = 0usize;
    let mut high = answer_chars.len();
    let mut fitted_runes = 0usize;
    while low <= high {
        let mid = low + (high - low) / 2;
        let mut candidate_answer: String = answer_chars[..mid].iter().collect();
        if mid < answer_chars.len() {
            candidate_answer.push('…');
        }
        let mut cand_card = card.clone();
        cand_card.answer = Some(candidate_answer);
        let candidate = build_turn_payload(&cand_card, &tools);
        if payload_bytes(&candidate) <= MAX_CARD_BYTES {
            fitted = candidate;
            fitted_runes = mid;
            low = mid.saturating_add(1);
        } else if mid == 0 {
            break;
        } else {
            high = mid - 1;
        }
    }

    Ok(RenderedTurnCard { payload: fitted, answer_truncated: truncated_by_runes || fitted_runes < answer_chars.len() })
}

/// Renders an interactive tool-approval Card 2.0 (`renderApprovalCard`).
pub fn render_approval_card(req: &PromptApprovalReq) -> Result<Value, ChannelError> {
    if req.request_id.as_str().trim().is_empty() || req.tool_name.trim().is_empty() {
        return Err(ChannelError::invalid_field("tool_name", "empty"));
    }
    let locale = CardLocale::parse(req.locale.as_deref());
    let c = copy(locale);
    let tool_name = truncate_runes(&req.tool_name, MAX_TOOL_NAME_RUNES);
    let reason = truncate_runes(&req.reason, MAX_APPROVAL_REASON_RUNES);
    let rule_note = req.rule_note.as_deref().map(str::trim).filter(|s| !s.is_empty()).unwrap_or(c.approval_rule);

    let mut lines =
        vec![format!("**{}**", c.approval_title), format!("{}: {}", c.approval_tool, escape_markdown(&tool_name))];
    if !reason.is_empty() {
        lines.push(format!("{}: {}", c.approval_reason, escape_markdown(&reason)));
    }
    lines.push(format!("<font color='grey'>{}</font>", escape_markdown(rule_note)));

    let allow_val = interaction_action_callback_value(InteractionAction::ApprovalDecide {
        request_id: req.request_id.clone(),
        decision: ApprovalDecisionKind::AllowOnce,
    });
    let deny_val = interaction_action_callback_value(InteractionAction::ApprovalDecide {
        request_id: req.request_id.clone(),
        decision: ApprovalDecisionKind::Deny,
    });

    let elements = vec![
        json!({
            "tag": "column_set",
            "element_id": "approval",
            "flex_mode": "none",
            "columns": [{
                "tag": "column",
                "width": "weighted",
                "weight": 1,
                "elements": [markdown_element("", &lines.join("\n\n"), "normal_v2")]
            }]
        }),
        json!({
            "tag": "column_set",
            "element_id": "approval_buttons",
            "flex_mode": "none",
            "horizontal_spacing": PANEL_SPACING,
            "columns": [
                approval_button(c.allow_once, "primary", allow_val),
                approval_button(c.deny, "default", deny_val),
            ]
        }),
    ];
    let payload = base_payload(&format!("{}: {}", c.approval_summary, req.tool_name), elements, None);
    ensure_card_budget(&payload)?;
    Ok(payload)
}

/// Renders the terminal settled decision Card 2.0 (`renderApprovalDecisionCard`).
pub fn render_approval_decision_card(outcome: ApprovalOutcome, tool_name: &str, locale: CardLocale) -> Value {
    let c = copy(locale);
    let (title, template) = match outcome {
        ApprovalOutcome::Approved => (c.approved, "green"),
        ApprovalOutcome::Denied => (c.rejected, "red"),
        ApprovalOutcome::Cancelled => (c.approval_cancelled, "grey"),
        ApprovalOutcome::Unavailable => (c.approval_unavailable, "red"),
    };
    let tool = escape_markdown(&truncate_runes(tool_name, MAX_TOOL_NAME_RUNES));
    base_payload(
        title,
        vec![markdown_element("approval", &format!("**{tool}**"), "normal_v2")],
        Some((title, template)),
    )
}

/// Renders a structured human-input Card 2.0 native `form` (`renderHumanInputCard`).
pub fn render_human_input_card(req: &PromptHumanInputReq) -> Result<Value, ChannelError> {
    req.validate()?;
    let locale = CardLocale::parse(req.locale.as_deref());
    let c = copy(locale);
    let title = req.title.as_deref().map(str::trim).filter(|s| !s.is_empty()).unwrap_or(c.human_input_title);

    let mut form_elements = vec![markdown_element(
        "",
        &format!("<font color='grey'>{}</font>", escape_markdown(c.human_input_safety)),
        "notation",
    )];

    for (idx, q) in req.questions.iter().enumerate() {
        form_elements.push(divider());
        let heading = format!("{}. {}", idx + 1, q.prompt);
        form_elements.push(plain_text_element(&heading, None));

        if !q.options.is_empty() {
            let descs: Vec<String> = q
                .options
                .iter()
                .filter_map(|o| {
                    o.description
                        .as_deref()
                        .map(str::trim)
                        .filter(|d| !d.is_empty())
                        .map(|d| format!("{} — {d}", o.label))
                })
                .collect();
            if !descs.is_empty() {
                form_elements.push(plain_text_element(&descs.join("\n"), Some("grey")));
            }
            let opts: Vec<Value> = q
                .options
                .iter()
                .map(|o| {
                    json!({
                        "text": { "tag": "plain_text", "content": escape_platform_markup(&o.label) },
                        "value": o.value,
                    })
                })
                .collect();
            form_elements.push(json!({
                "tag": if q.multi_select { "multi_select_static" } else { "select_static" },
                "name": format!("q{idx}"),
                "required": false,
                "type": "default",
                "width": "fill",
                "placeholder": { "tag": "plain_text", "content": c.human_input_select_placeholder },
                "options": opts,
            }));
        }

        if q.allow_free_text || q.options.is_empty() {
            form_elements.push(json!({
                "tag": "input",
                "name": format!("c{idx}"),
                "required": q.options.is_empty() && q.required,
                "width": "fill",
                "input_type": "multiline_text",
                "rows": if q.options.is_empty() { 3 } else { 2 },
                "max_length": HUMAN_INPUT_MAX_CUSTOM_LEN,
                "placeholder": {
                    "tag": "plain_text",
                    "content": if q.options.is_empty() {
                        c.human_input_text_placeholder
                    } else {
                        c.human_input_custom_placeholder
                    }
                }
            }));
        }
    }

    form_elements.push(json!({
        "tag": "button",
        "name": HUMAN_INPUT_SUBMIT_NAME,
        "text": { "tag": "plain_text", "content": c.human_input_submit },
        "type": "primary_filled",
        "width": "fill",
        "size": "medium",
        "form_action_type": "submit",
        "behaviors": [{
            "type": "callback",
            "value": {
                "action_id": ACTION_HUMAN_INPUT_SUBMIT,
                "request_id": req.request_id.as_str(),
            }
        }]
    }));

    let cancel_val =
        interaction_action_callback_value(InteractionAction::HumanInputCancel { request_id: req.request_id.clone() });
    let elements = vec![
        json!({
            "tag": "form",
            "name": HUMAN_INPUT_FORM_NAME,
            "direction": "vertical",
            "vertical_spacing": PANEL_SPACING,
            "elements": form_elements,
        }),
        json!({
            "tag": "button",
            "text": { "tag": "plain_text", "content": c.human_input_cancel },
            "type": "default",
            "width": "fill",
            "size": "medium",
            "behaviors": [{
                "type": "callback",
                "value": cancel_val,
            }]
        }),
    ];

    let payload = base_payload(c.human_input_summary, elements, Some((title, "blue")));
    ensure_card_budget(&payload)?;
    Ok(payload)
}

/// Renders the terminal settled human-input Card 2.0 (`renderHumanInputTerminalCard`).
pub fn render_human_input_terminal_card(outcome: HumanInputOutcome, locale: CardLocale) -> Value {
    let c = copy(locale);
    let (title, template) = match outcome {
        HumanInputOutcome::Submitted => (c.human_input_submitted, "green"),
        HumanInputOutcome::Cancelled => (c.human_input_cancelled, "grey"),
        HumanInputOutcome::TimedOut => (c.human_input_timed_out, "orange"),
        HumanInputOutcome::Unavailable => (c.human_input_unavailable, "red"),
    };
    base_payload(
        title,
        vec![markdown_element("", &format!("**{}**", escape_markdown(title)), "normal_v2")],
        Some((title, template)),
    )
}

/// Renders a proactive Completion (`blue`) / Attention (`orange`) Card 2.0 (`renderNotifyCard`).
pub fn render_notify_card(req: &ProactiveNotifyReq) -> Result<Value, ChannelError> {
    req.validate()?;
    let locale = CardLocale::parse(req.locale.as_deref());
    let c = copy(locale);
    let (title, template) = match req.kind {
        ProactiveNotifyKind::Completion => (c.notify_completion_title, "blue"),
        ProactiveNotifyKind::Attention => (c.notify_attention_title, "orange"),
    };
    let summary = escape_markdown(&truncate_runes(&req.summary, MAX_ANSWER_RUNES));
    let body = match &req.mention {
        Some(m) => format!("<at id=\"{}\"></at> {summary}", escape_platform_markup(m.id.as_str())),
        None => summary,
    };
    let payload = base_payload(
        title,
        vec![markdown_element("notify", &format!("**{}**\n{body}", escape_markdown(title)), "normal_v2")],
        Some((title, template)),
    );
    ensure_card_budget(&payload)?;
    Ok(payload)
}

/// Renders a generic [`SemanticCard`] into Feishu Card 2.0 JSON (used for `InteractionAck::UpdateCard`
/// or Bot outbound card blocks).
pub fn render_semantic_card(card: &SemanticCard) -> Value {
    let title = card.header.as_ref().map(|h| h.title.as_str()).unwrap_or("");
    let header = card.header.as_ref().map(|h| {
        let tpl = match h.tone {
            CardTone::Neutral => "grey",
            CardTone::Info => "blue",
            CardTone::Success => "green",
            CardTone::Warn => "orange",
            CardTone::Danger => "red",
        };
        (h.title.as_str(), tpl)
    });
    let mut elements = Vec::new();
    let body_text: String =
        card.body.iter().map(block_plain_preview).filter(|s| !s.is_empty()).collect::<Vec<_>>().join("\n\n");
    if !body_text.is_empty() {
        elements.push(markdown_element(
            "body",
            &escape_platform_markup(&compact_markdown_headings(&body_text)),
            "normal_v2",
        ));
    }
    if !card.fields.is_empty() {
        let lines: Vec<String> = card
            .fields
            .iter()
            .map(|f| format!("**{}**: {}", escape_markdown(&f.label), escape_markdown(&f.value)))
            .collect();
        if !elements.is_empty() {
            elements.push(divider());
        }
        elements.push(markdown_element("fields", &lines.join("\n"), "normal_v2"));
    }
    base_payload(if title.is_empty() { &body_text } else { title }, elements, header)
}

/// Continuation header label localized for long-answer follow-up messages.
pub fn continuation_header(locale: CardLocale) -> &'static str {
    copy(locale).continuation_header
}

/// Deterministic paragraph & fenced code-block splitter for long-answer continuations and
/// failed-card plain-text fallbacks (4000 runes default, neutralizing bare `<at>` tags).
pub fn split_continuation_chunks(text: &str, header_prefix: Option<&str>, max_runes: usize) -> Vec<String> {
    let safe = neutralize_raw_at_tags(&text.replace("\r\n", "\n"));
    let prefix = header_prefix.unwrap_or("");
    let reserve = prefix.chars().count() + 16;
    let budget = max_runes.saturating_sub(reserve).max(128);

    let pieces = split_preserving_fences(&safe, budget);
    let total = pieces.len();
    pieces
        .into_iter()
        .enumerate()
        .map(|(i, p)| {
            let mut out = String::new();
            if i == 0 && !prefix.is_empty() {
                out.push_str(prefix);
                out.push('\n');
            }
            out.push_str(&p);
            if total > 1 {
                out.push_str(&format!("\n({}/{})", i + 1, total));
            }
            out
        })
        .collect()
}

fn split_preserving_fences(text: &str, max_runes: usize) -> Vec<String> {
    enum Unit {
        Para(String),
        Fence { lang: String, lines: Vec<String> },
    }
    let mut units = Vec::new();
    let lines: Vec<&str> = text.lines().collect();
    let mut i = 0;
    let mut pbuf = Vec::new();
    let flush_p = |pbuf: &mut Vec<&str>, units: &mut Vec<Unit>| {
        if !pbuf.is_empty() {
            units.push(Unit::Para(pbuf.join("\n")));
            pbuf.clear();
        }
    };
    while i < lines.len() {
        let t = lines[i].trim();
        if let Some(rest) = t.strip_prefix("```") {
            flush_p(&mut pbuf, &mut units);
            let lang = rest.trim().to_string();
            i += 1;
            let mut clines = Vec::new();
            while i < lines.len() {
                if lines[i].trim() == "```" {
                    i += 1;
                    break;
                }
                clines.push(lines[i].to_string());
                i += 1;
            }
            units.push(Unit::Fence { lang, lines: clines });
            continue;
        }
        if t.is_empty() {
            flush_p(&mut pbuf, &mut units);
            i += 1;
            continue;
        }
        pbuf.push(lines[i]);
        i += 1;
    }
    flush_p(&mut pbuf, &mut units);

    let mut chunks = Vec::new();
    let mut cur = String::new();
    let flush_cur = |cur: &mut String, chunks: &mut Vec<String>| {
        let t = cur.trim();
        if !t.is_empty() {
            chunks.push(t.to_string());
        }
        cur.clear();
    };

    for unit in units {
        match unit {
            Unit::Para(p) => {
                let sep = if cur.is_empty() { "" } else { "\n\n" };
                if cur.chars().count() + sep.len() + p.chars().count() <= max_runes {
                    cur.push_str(sep);
                    cur.push_str(&p);
                } else {
                    flush_cur(&mut cur, &mut chunks);
                    for sub in split_plain_lines(&p, max_runes) {
                        flush_cur(&mut cur, &mut chunks);
                        cur.push_str(&sub);
                    }
                }
            }
            Unit::Fence { lang, lines } => {
                let open = format!("```{lang}");
                let full = format!("{open}\n{}\n```", lines.join("\n"));
                let sep = if cur.is_empty() { "" } else { "\n\n" };
                if cur.chars().count() + sep.len() + full.chars().count() <= max_runes {
                    cur.push_str(sep);
                    cur.push_str(&full);
                    continue;
                }
                flush_cur(&mut cur, &mut chunks);
                let inner_budget = max_runes.saturating_sub(open.chars().count() + 6).max(32);
                let mut buf = String::new();
                for line in lines {
                    for piece in split_single_line(&line, inner_budget) {
                        let ls = if buf.is_empty() { "" } else { "\n" };
                        if buf.chars().count() + ls.len() + piece.chars().count() <= inner_budget {
                            buf.push_str(ls);
                            buf.push_str(&piece);
                        } else {
                            if !buf.is_empty() {
                                chunks.push(format!("{open}\n{buf}\n```"));
                                buf.clear();
                            }
                            buf.push_str(&piece);
                        }
                    }
                }
                if !buf.is_empty() {
                    cur = format!("{open}\n{buf}\n```");
                }
            }
        }
    }
    flush_cur(&mut cur, &mut chunks);
    if chunks.is_empty() {
        chunks.push(String::new());
    }
    chunks
}

fn split_plain_lines(para: &str, max_runes: usize) -> Vec<String> {
    if para.chars().count() <= max_runes {
        return vec![para.to_string()];
    }
    let mut out = Vec::new();
    let mut cur = String::new();
    for line in para.lines() {
        for piece in split_single_line(line, max_runes) {
            let sep = if cur.is_empty() { "" } else { "\n" };
            if cur.chars().count() + sep.len() + piece.chars().count() <= max_runes {
                cur.push_str(sep);
                cur.push_str(&piece);
            } else {
                if !cur.is_empty() {
                    out.push(std::mem::take(&mut cur));
                }
                cur.push_str(&piece);
            }
        }
    }
    if !cur.is_empty() {
        out.push(cur);
    }
    out
}

fn split_single_line(line: &str, max_runes: usize) -> Vec<String> {
    if line.chars().count() <= max_runes {
        return vec![line.to_string()];
    }
    let mut out = Vec::new();
    let mut rest = line;
    while !rest.is_empty() {
        if rest.chars().count() <= max_runes {
            out.push(rest.to_string());
            break;
        }
        let end_byte = rest.char_indices().nth(max_runes).map_or(rest.len(), |(i, _)| i);
        let split_at = rest[..end_byte].rfind(char::is_whitespace).filter(|&p| p > end_byte / 2).unwrap_or(end_byte);
        out.push(rest[..split_at].trim_end().to_string());
        rest = rest[split_at..].trim_start();
    }
    out
}

fn normalize_tools(tools: &[ToolCardEntry]) -> Vec<ToolCardEntry> {
    let start = tools.len().saturating_sub(MAX_VISIBLE_TOOLS);
    tools[start..]
        .iter()
        .map(|t| ToolCardEntry {
            id: t.id.clone(),
            category: t.category,
            name: truncate_runes(&t.name, MAX_TOOL_NAME_RUNES),
            detail: t.detail.as_deref().map(|d| truncate_runes(d, MAX_TOOL_DETAIL_RUNES)),
            status: t.status,
            started_at_ms: t.started_at_ms,
            finished_at_ms: t.finished_at_ms,
            duration_ms: t.duration_ms,
        })
        .collect()
}

fn status_text(status: TurnCardStatus, locale: CardLocale) -> &'static str {
    let c = copy(locale);
    match status {
        TurnCardStatus::Running => c.running,
        TurnCardStatus::Completed => c.completed,
        TurnCardStatus::Failed => c.failed,
        TurnCardStatus::Blocked => c.blocked,
        TurnCardStatus::Cancelled => c.cancelled,
        TurnCardStatus::Limited => c.limited,
    }
}

fn attention_header(status: TurnCardStatus, locale: CardLocale) -> Option<(&'static str, &'static str)> {
    let c = copy(locale);
    match status {
        TurnCardStatus::Running | TurnCardStatus::Completed => None,
        TurnCardStatus::Failed => Some((c.failed, "red")),
        TurnCardStatus::Blocked => Some((c.blocked, "orange")),
        TurnCardStatus::Cancelled => Some((c.cancelled, "grey")),
        TurnCardStatus::Limited => Some((c.limited, "orange")),
    }
}

fn card_summary(card: &TurnCardInput) -> String {
    let answer_line = card
        .answer
        .as_deref()
        .map(|a| compact_markdown_headings(a).replace("**", "").split_whitespace().collect::<Vec<_>>().join(" "))
        .filter(|s| !s.is_empty());
    let summary = answer_line.unwrap_or_else(|| status_text(card.status, card.locale).to_string());
    truncate_runes(&summary, MAX_SUMMARY_RUNES)
}

fn loading_icon(image_key: Option<&str>) -> Value {
    match image_key.filter(|k| !k.trim().is_empty()) {
        Some(key) => json!({ "tag": "custom_icon", "img_key": key }),
        None => json!({ "tag": "standard_icon", "token": "loading_outlined", "color": "blue" }),
    }
}

fn turn_status_icon(card: &TurnCardInput) -> Value {
    match card.status {
        TurnCardStatus::Running => loading_icon(card.loading_image_key.as_deref()),
        TurnCardStatus::Completed => json!({ "tag": "standard_icon", "token": "done_outlined", "color": "green" }),
        TurnCardStatus::Failed => json!({ "tag": "standard_icon", "token": "close_outlined", "color": "red" }),
        TurnCardStatus::Blocked | TurnCardStatus::Limited => {
            json!({ "tag": "standard_icon", "token": "warning_outlined", "color": "orange" })
        }
        TurnCardStatus::Cancelled => json!({ "tag": "standard_icon", "token": "close_outlined", "color": "grey" }),
    }
}

fn divider() -> Value {
    json!({ "tag": "hr" })
}

fn markdown_element(element_id: &str, content: &str, text_size: &str) -> Value {
    let mut obj = Map::new();
    obj.insert("tag".into(), json!("markdown"));
    if !element_id.is_empty() {
        obj.insert("element_id".into(), json!(element_id));
    }
    obj.insert("content".into(), json!(content));
    obj.insert("text_align".into(), json!("left"));
    obj.insert("text_size".into(), json!(text_size));
    obj.insert("margin".into(), json!(NO_MARGIN));
    Value::Object(obj)
}

fn plain_text_element(content: &str, text_color: Option<&str>) -> Value {
    let mut text = Map::new();
    text.insert("tag".into(), json!("plain_text"));
    text.insert("content".into(), json!(escape_platform_markup(content)));
    text.insert("text_size".into(), json!("normal_v2"));
    text.insert("text_align".into(), json!("left"));
    if let Some(color) = text_color {
        text.insert("text_color".into(), json!(color));
    }
    json!({
        "tag": "div",
        "text": Value::Object(text),
        "margin": NO_MARGIN,
    })
}

fn tool_duration(tool: &ToolCardEntry, now_ms: i64) -> Option<String> {
    if let Some(ms) = tool.duration_ms {
        return Some(format!("{:.1}s", (ms as f64) / 1000.0));
    }
    let end = match tool.status {
        ActivityStatus::Running => now_ms,
        ActivityStatus::Succeeded | ActivityStatus::Failed | ActivityStatus::Cancelled => tool.finished_at_ms?,
    };
    let delta = end.saturating_sub(tool.started_at_ms).max(0) as f64;
    Some(format!("{:.1}s", delta / 1000.0))
}

fn tool_elements(card: &TurnCardInput, visible: &[ToolCardEntry]) -> Vec<Value> {
    let hidden = card.tools.len().saturating_sub(visible.len());
    let mut elements = Vec::new();
    if hidden > 0 {
        let c = copy(card.locale);
        elements.push(markdown_element(
            "",
            &format!("<font color='grey'>{hidden} {}</font>", c.earlier_tools),
            "notation",
        ));
    }
    for tool in visible {
        let (mark, color, icon_token) = match tool.status {
            ActivityStatus::Running => ("⏳", "blue", "loading_outlined"),
            ActivityStatus::Succeeded => ("✓", "green", "done_outlined"),
            ActivityStatus::Failed => ("✕", "red", "close_outlined"),
            ActivityStatus::Cancelled => ("✕", "grey", "close_outlined"),
        };
        let time = tool_duration(tool, card.updated_at_ms)
            .map(|d| format!(" <font color='grey'>· {d}</font>"))
            .unwrap_or_default();
        let emoji = tool_category_emoji(tool.category);
        let detail_elems = match tool.detail.as_deref().filter(|d| !d.is_empty()) {
            Some(detail) => {
                let mut elem =
                    markdown_element("", &format!("<font color='grey'>{}</font>", escape_markdown(detail)), "notation");
                let icon = if tool.status == ActivityStatus::Running {
                    loading_icon(card.loading_image_key.as_deref())
                } else {
                    json!({ "tag": "standard_icon", "token": icon_token, "color": color })
                };
                if let Some(obj) = elem.as_object_mut() {
                    obj.insert("icon".into(), icon);
                }
                vec![elem]
            }
            None => Vec::new(),
        };
        elements.push(json!({
            "tag": "collapsible_panel",
            "direction": "vertical",
            "vertical_spacing": PANEL_SPACING,
            "padding": PANEL_PADDING,
            "background_color": PANEL_BG,
            "expanded": tool.status == ActivityStatus::Running,
            "header": {
                "title": {
                    "tag": "markdown",
                    "content": format!(
                        "<font color='{color}'>{mark}</font> {emoji} **{}**{time}",
                        escape_markdown(&tool.name)
                    ),
                },
                "background_color": PANEL_BG,
                "vertical_align": "center",
                "padding": PANEL_HEADER_PADDING,
                "icon": {
                    "tag": "standard_icon",
                    "token": PANEL_CHEVRON,
                    "size": PANEL_CHEVRON_SIZE,
                },
                "icon_position": "right",
                "icon_expanded_angle": PANEL_EXPANDED_ANGLE,
            },
            "border": { "color": PANEL_BORDER, "corner_radius": PANEL_RADIUS },
            "elements": detail_elems,
        }));
    }
    elements
}

fn reasoning_element(card: &TurnCardInput) -> Option<Value> {
    let content = match card.process_text.as_deref().filter(|s| !s.is_empty()) {
        Some(text) => text,
        None if card.status == TurnCardStatus::Running => status_text(card.status, card.locale),
        None => return None,
    };
    Some(json!({
        "tag": "div",
        "text": {
            "tag": "plain_text",
            "content": escape_platform_markup(content),
            "text_size": "normal_v2",
            "text_color": "grey",
            "text_align": "left",
            "lines": MAX_REASONING_LINES,
        },
        "icon": turn_status_icon(card),
        "margin": NO_MARGIN,
    }))
}

fn execution_panel(card: &TurnCardInput, visible_tools: &[ToolCardEntry]) -> Option<Value> {
    let has_process = card.process_text.as_deref().is_some_and(|s| !s.is_empty());
    if visible_tools.is_empty() && !has_process && card.status != TurnCardStatus::Running {
        return None;
    }
    let mut elements = tool_elements(card, visible_tools);
    if let Some(reasoning) = reasoning_element(card) {
        elements.insert(0, reasoning);
    }
    Some(json!({
        "tag": "collapsible_panel",
        "element_id": "execution_panel",
        "direction": "vertical",
        "vertical_spacing": PANEL_SPACING,
        "padding": PANEL_PADDING,
        "background_color": PANEL_BG,
        "expanded": card.status == TurnCardStatus::Running,
        "header": {
            "title": {
                "tag": "markdown",
                "content": copy(card.locale).execution_title,
            },
            "background_color": PANEL_BG,
            "vertical_align": "center",
            "padding": PANEL_HEADER_PADDING,
            "icon": {
                "tag": "standard_icon",
                "token": PANEL_CHEVRON,
                "size": PANEL_CHEVRON_SIZE,
            },
            "icon_position": "right",
            "icon_expanded_angle": PANEL_EXPANDED_ANGLE,
        },
        "border": { "color": PANEL_BORDER, "corner_radius": PANEL_RADIUS },
        "elements": elements,
    }))
}

fn plan_element(todos: &[TurnPlanItem], locale: CardLocale) -> Option<Value> {
    if todos.is_empty() {
        return None;
    }
    let start = todos.len().saturating_sub(MAX_VISIBLE_TODOS);
    let visible = &todos[start..];
    let hidden = todos.len().saturating_sub(visible.len());
    let c = copy(locale);
    let mut lines = vec![c.plan_title.to_string()];
    if hidden > 0 {
        lines.push(format!("<font color='grey'>{hidden} {}</font>", c.earlier_todos));
    }
    for item in visible {
        let icon = match item.status {
            TurnPlanStatus::Pending => "○",
            TurnPlanStatus::InProgress => "◉",
            TurnPlanStatus::Completed => "✓",
            TurnPlanStatus::Failed => "✕",
        };
        lines.push(format!("{icon} {}", escape_markdown(&truncate_runes(&item.content, MAX_TODO_RUNES))));
    }
    Some(markdown_element("plan", &lines.join("\n"), "normal_v2"))
}

fn stop_element(turn_id: &TurnId, locale: CardLocale) -> Value {
    let val = interaction_action_callback_value(InteractionAction::TurnStop { turn_id: turn_id.clone() });
    json!({
        "tag": "column_set",
        "element_id": "turn_stop",
        "flex_mode": "none",
        "columns": [{
            "tag": "column",
            "width": "weighted",
            "weight": 1,
            "elements": [{
                "tag": "button",
                "text": { "tag": "plain_text", "content": copy(locale).stop },
                "type": "danger",
                "width": "fill",
                "size": "medium",
                "behaviors": [{
                    "type": "callback",
                    "value": val,
                }]
            }]
        }]
    })
}

fn footer_element(card: &TurnCardInput) -> Value {
    let c = copy(card.locale);
    let elapsed_ms = card
        .usage
        .as_ref()
        .and_then(|u| u.elapsed_ms)
        .unwrap_or_else(|| card.updated_at_ms.saturating_sub(card.started_at_ms).max(0) as u64);
    let elapsed = format!("{:.1}{}", (elapsed_ms as f64) / 1000.0, c.seconds);
    let mut parts = vec![status_text(card.status, card.locale).to_string(), elapsed];

    if let Some(u) = &card.usage {
        if let Some(win) = u.context_window
            && win > 0
        {
            let ctx = match u.context_used {
                Some(used) => {
                    format!("{} / {} ({})", compact_tokens(used), compact_tokens(win), compact_pct(used, win))
                        .replace(" / ", "/")
                }
                None => compact_tokens(win),
            };
            parts.push(format!("{} {ctx}", c.context));
        }
        if let Some(inp) = u.input_tokens {
            parts.push(format!("{} {}", c.input_tokens, compact_tokens(inp)));
            let cr = u.cache_read_tokens.unwrap_or(0);
            let cw = u.cache_write_tokens.unwrap_or(0);
            let cacheable = inp.saturating_add(cr).saturating_add(cw);
            if cacheable > 0 && u.cache_read_tokens.is_some() {
                parts.push(format!("{} {} ({})", c.cache_read_tokens, compact_tokens(cr), compact_pct(cr, cacheable)));
            }
            if cw > 0 {
                parts.push(format!("{} {}", c.cache_write_tokens, compact_tokens(cw)));
            }
        }
        if let Some(out) = u.output_tokens {
            parts.push(format!("{} {}", c.output_tokens, compact_tokens(out)));
        }
        if let Some(rsn) = u.reasoning_tokens
            && rsn > 0
        {
            parts.push(format!("{} {}", c.reasoning_tokens, compact_tokens(rsn)));
        }
    }
    if let Some(sig) =
        card.footer.as_ref().and_then(|f| f.signature.as_deref()).map(str::trim).filter(|s| !s.is_empty())
    {
        parts.push(escape_markdown(sig));
    }

    json!({
        "tag": "column_set",
        "element_id": "meta",
        "flex_mode": "none",
        "columns": [{
            "tag": "column",
            "width": "weighted",
            "weight": 1,
            "elements": [markdown_element("", &format!("<font color='grey'>{}</font>", parts.join(" · ")), "notation")]
        }]
    })
}

fn compact_tokens(tokens: u64) -> String {
    if tokens < 1_000 {
        return tokens.to_string();
    }
    let (div, suffix) = if tokens < 1_000_000 { (1_000.0, "K") } else { (1_000_000.0, "M") };
    let formatted = format!("{:.1}", (tokens as f64) / div);
    format!("{}{suffix}", formatted.trim_end_matches(".0"))
}

fn compact_pct(value: u64, total: u64) -> String {
    if total == 0 {
        return "0%".to_string();
    }
    let formatted = format!("{:.1}", ((value as f64) / (total as f64)) * 100.0);
    format!("{}%", formatted.trim_end_matches(".0"))
}

fn build_turn_payload(card: &TurnCardInput, visible_tools: &[ToolCardEntry]) -> Value {
    let mut elements = Vec::new();
    if let Some(panel) = execution_panel(card, visible_tools) {
        elements.push(panel);
    }
    if let Some(plan) = plan_element(&card.todos, card.locale) {
        if !elements.is_empty() {
            elements.push(divider());
        }
        elements.push(plan);
    }
    if let Some(answer) = card.answer.as_deref().filter(|s| !s.is_empty()) {
        if !elements.is_empty() {
            elements.push(divider());
        }
        elements.push(markdown_element(
            "answer",
            &escape_platform_markup(&compact_markdown_headings(answer)),
            "normal_v2",
        ));
    }
    if let Some(err) = card.error.as_deref().filter(|s| !s.is_empty()) {
        if !elements.is_empty() {
            elements.push(divider());
        }
        elements.push(markdown_element(
            "error",
            &format!("<font color='red'>{}</font>", escape_markdown(err)),
            "normal_v2",
        ));
    }
    if card.status == TurnCardStatus::Running && card.can_stop {
        if !elements.is_empty() {
            elements.push(divider());
        }
        elements.push(stop_element(&card.turn_id, card.locale));
    }
    if !elements.is_empty() {
        elements.push(divider());
    }
    elements.push(footer_element(card));

    base_payload(&card_summary(card), elements, attention_header(card.status, card.locale))
}

fn base_payload(summary: &str, elements: Vec<Value>, header: Option<(&str, &str)>) -> Value {
    let mut payload = json!({
        "schema": "2.0",
        "config": {
            "update_multi": true,
            "summary": {
                "content": escape_platform_markup(&truncate_runes(summary, MAX_SUMMARY_RUNES))
            },
            "style": {
                "text_size": {
                    "normal_v2": {
                        "default": "normal",
                        "pc": "normal",
                        "mobile": "normal",
                    }
                }
            }
        },
        "body": {
            "direction": "vertical",
            "horizontal_spacing": SPACING,
            "vertical_spacing": SPACING,
            "horizontal_align": "left",
            "vertical_align": "top",
            "padding": PADDING,
            "elements": elements,
        }
    });
    if let Some((title, template)) = header
        && let Some(obj) = payload.as_object_mut()
    {
        obj.insert(
            "header".into(),
            json!({
                "title": { "tag": "plain_text", "content": title },
                "template": template,
                "padding": PADDING,
            }),
        );
    }
    payload
}

fn approval_button(label: &str, button_type: &str, callback_val: Value) -> Value {
    json!({
        "tag": "column",
        "width": "weighted",
        "weight": 1,
        "vertical_align": "center",
        "elements": [{
            "tag": "button",
            "text": { "tag": "plain_text", "content": label },
            "type": button_type,
            "width": "fill",
            "size": "medium",
            "behaviors": [{
                "type": "callback",
                "value": callback_val,
            }]
        }]
    })
}

fn interaction_action_callback_value(action: InteractionAction) -> Value {
    let (action_id, values) = action.to_action_and_values();
    let mut obj = Map::new();
    obj.insert("action_id".into(), json!(action_id.as_str()));
    for (k, v) in values {
        obj.insert(k, json!(v));
    }
    Value::Object(obj)
}

fn payload_bytes(payload: &Value) -> usize {
    serde_json::to_vec(payload).map_or(usize::MAX, |b| b.len())
}

fn ensure_card_budget(payload: &Value) -> Result<(), ChannelError> {
    if payload_bytes(payload) > MAX_CARD_BYTES {
        Err(ChannelError::simple(ChannelErrorCode::ContentTooLarge, RetryDirective::Never, ErrorScope::Operation))
    } else {
        Ok(())
    }
}

fn block_plain_preview(block: &ContentBlock) -> String {
    match block {
        ContentBlock::Paragraph { inlines } | ContentBlock::Heading { inlines, .. } => inlines
            .iter()
            .filter_map(|n| match n {
                steve_channel_api::InlineNode::Text { text } => Some(text.as_str()),
                _ => None,
            })
            .collect::<String>(),
        ContentBlock::CodeBlock { code, .. } => format!("```\n{code}\n```"),
        _ => String::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use steve_channel_api::{
        AccountMode, DEFAULT_HUMAN_INPUT_TIMEOUT_SECS, HumanInputOption, HumanInputQuestion, IdempotencyKey,
        OutboundTarget, PrincipalId, PrincipalRef, PromptRequestId,
    };

    #[test]
    fn live_card_matches_dsh_layout_headers_collapse_and_icons() {
        let running = TurnCardInput {
            turn_id: TurnId::new("t1"),
            locale: CardLocale::ZhCn,
            status: TurnCardStatus::Running,
            process_text: Some("Inspecting repo...".to_string()),
            answer: None,
            error: None,
            tools: vec![
                ToolCardEntry {
                    id: "a1".into(),
                    category: ToolCategory::Read,
                    name: "read_file".into(),
                    detail: Some("src/lib.rs".into()),
                    status: ActivityStatus::Running,
                    started_at_ms: 1_000,
                    finished_at_ms: None,
                    duration_ms: None,
                },
                ToolCardEntry {
                    id: "a2".into(),
                    category: ToolCategory::Shell,
                    name: "bash".into(),
                    detail: Some("cargo test".into()),
                    status: ActivityStatus::Succeeded,
                    started_at_ms: 500,
                    finished_at_ms: Some(1_200),
                    duration_ms: Some(700),
                },
            ],
            todos: vec![TurnPlanItem { content: "Check tests".into(), status: TurnPlanStatus::InProgress }],
            started_at_ms: 0,
            updated_at_ms: 1_500,
            usage: Some(TurnUsage {
                elapsed_ms: Some(1_500),
                context_used: Some(12_000),
                context_window: Some(200_000),
                input_tokens: Some(10_000),
                cache_read_tokens: Some(4_000),
                cache_write_tokens: Some(0),
                output_tokens: Some(200),
                reasoning_tokens: Some(50),
            }),
            footer: None,
            loading_image_key: Some("img_loading_1".into()),
            can_stop: true,
        };
        let rendered = render_turn_card_with_meta(&running).unwrap();
        assert_eq!(rendered.payload["schema"], "2.0");
        assert!(rendered.payload.get("header").is_none(), "running card must have NO header banner");
        let elems = rendered.payload["body"]["elements"].as_array().unwrap();
        let panel = elems.iter().find(|e| e["element_id"] == "execution_panel").unwrap();
        assert_eq!(panel["expanded"], true);
        assert_eq!(panel["elements"][0]["icon"]["tag"], "custom_icon");
        assert_eq!(panel["elements"][0]["icon"]["img_key"], "img_loading_1");
        assert!(elems.iter().any(|e| e["element_id"] == "turn_stop"));
        assert!(elems.iter().any(|e| e["element_id"] == "plan"));
        assert!(elems.iter().any(|e| e["element_id"] == "meta"));

        // Completed state: collapses execution_panel, removes turn_stop, still no header.
        let mut completed = running.clone();
        completed.status = TurnCardStatus::Completed;
        completed.answer = Some("## Summary\nAll green.".into());
        let done = render_turn_card_with_meta(&completed).unwrap();
        assert!(done.payload.get("header").is_none());
        let done_elems = done.payload["body"]["elements"].as_array().unwrap();
        assert_eq!(done_elems[0]["expanded"], false);
        assert!(!done_elems.iter().any(|e| e["element_id"] == "turn_stop"));
        let ans = done_elems.iter().find(|e| e["element_id"] == "answer").unwrap();
        assert_eq!(ans["content"], "**Summary**\nAll green.");

        // Failed state: shows red attention header.
        let mut failed = running;
        failed.status = TurnCardStatus::Failed;
        failed.error = Some("Compile error".into());
        let f = render_turn_card_with_meta(&failed).unwrap();
        assert_eq!(f.payload["header"]["template"], "red");
    }

    #[test]
    fn binary_search_fits_huge_answer_within_28_kib_and_flags_truncation() {
        let huge = "你".repeat(MAX_ANSWER_RUNES + 2_000);
        let input = TurnCardInput {
            turn_id: TurnId::new("t_huge"),
            locale: CardLocale::ZhCn,
            status: TurnCardStatus::Completed,
            process_text: None,
            answer: Some(huge),
            error: None,
            tools: Vec::new(),
            todos: Vec::new(),
            started_at_ms: 0,
            updated_at_ms: 2_000,
            usage: None,
            footer: None,
            loading_image_key: None,
            can_stop: false,
        };
        let rendered = render_turn_card_with_meta(&input).unwrap();
        assert!(rendered.answer_truncated);
        assert!(payload_bytes(&rendered.payload) <= MAX_CARD_BYTES);
    }

    #[test]
    fn approval_human_input_and_notify_cards_match_dsh_contract() {
        let apr = render_approval_card(&PromptApprovalReq {
            request_id: PromptRequestId::new("apr_1"),
            idempotency_key: IdempotencyKey::new("k1"),
            expected_sender: PrincipalId::new("bot_1"),
            expected_mode: AccountMode::Bot,
            turn_id: None,
            target: OutboundTarget::main_timeline("chat_1"),
            requester: PrincipalRef::human("u_1", "Ada"),
            tool_name: "shell.exec".into(),
            reason: "Run tests".into(),
            rule_note: None,
            locale: Some("zh-CN".into()),
        })
        .unwrap();
        assert_eq!(apr["schema"], "2.0");
        assert!(apr.to_string().contains("允许一次"));

        let ask = render_human_input_card(&PromptHumanInputReq {
            request_id: PromptRequestId::new("ask_1"),
            idempotency_key: IdempotencyKey::new("k2"),
            expected_sender: PrincipalId::new("bot_1"),
            expected_mode: AccountMode::Bot,
            turn_id: None,
            target: OutboundTarget::main_timeline("chat_1"),
            requester: PrincipalRef::human("u_1", "Ada"),
            title: Some("Deploy target".into()),
            questions: vec![HumanInputQuestion {
                id: "env".into(),
                prompt: "Which env?".into(),
                options: vec![
                    HumanInputOption { value: "staging".into(), label: "Staging".into(), description: None },
                    HumanInputOption { value: "prod".into(), label: "Prod".into(), description: None },
                ],
                multi_select: false,
                allow_free_text: true,
                required: true,
            }],
            timeout_secs: DEFAULT_HUMAN_INPUT_TIMEOUT_SECS,
            locale: Some("zh-CN".into()),
        })
        .unwrap();
        assert_eq!(ask["header"]["template"], "blue");
        assert_eq!(ask["body"]["elements"][0]["tag"], "form");

        let notify = render_notify_card(&ProactiveNotifyReq {
            idempotency_key: IdempotencyKey::new("k3"),
            expected_sender: PrincipalId::new("bot_1"),
            expected_mode: AccountMode::Bot,
            target: OutboundTarget::main_timeline("chat_1"),
            kind: ProactiveNotifyKind::Attention,
            summary: "Needs your review.".into(),
            mention: Some(PrincipalRef::human("ou_123", "Ada")),
            locale: Some("zh-CN".into()),
        })
        .unwrap();
        assert_eq!(notify["header"]["template"], "orange");
        assert!(notify["body"]["elements"][0]["content"].as_str().unwrap().contains("<at id=\"ou_123\"></at>"));
    }
}
