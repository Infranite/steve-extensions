//! Structured Feishu / Lark Card 1.0 & Card 2.0 parser into platform-neutral `channel.v2` [`SemanticCard`].
//!
//! Handles all card payload shapes produced by `openlark-gateway` (`card_raw.v1`):
//! - **Card JSON 2.0** (`schema: "2.0"` + `body.elements`, `behaviors`, `table`, `column_set`,
//!   `collapsible_panel`, `hr`, `img`, `note`, `button`, select controls)
//! - **Card JSON 1.0** (`elements` / `i18n_elements`, `div.fields`, `note`, `action`, `multi_url`)
//! - **Lark protobuf raw** (`header.property`, `newBody`, camelCase fields, `markdown.property.elements` AST)
//! - **Flattened** (`title` + 2D `elements: [[{tag}]]`)
//! - **Downgrade / fallback suppression**: drops single-line client-upgrade downgrade stubs
//!   (`"请升级至最新版本客户端，以查看内容"` etc.) without erasing legitimate business content.

use std::collections::{BTreeMap, HashMap, HashSet};

use serde_json::{Map, Value};
use steve_channel_api::{
    ActionId, AssetId, AttachmentRef, CardAction, CardActionStyle, CardField, CardHeader, CardSelectOption, CardTone,
    ContentBlock, ContentFidelity, ContentProvenance, InlineNode, MAX_ATTACHMENTS_PER_MESSAGE, MediaKind,
    MentionTarget, MessageContent, PrincipalRef, SemanticCard, TextStyleFlags, UnsupportedCategory, is_valid_opaque_id,
};

use crate::gateway::wire::{Content, GwAttachment, GwCardActionLink, Mention};
use crate::map::{
    is_forbidden_placeholder, is_safe_media_segment, map_gw_attachment, parse_inlines_with_mentions,
    parse_markdown_blocks, unsupported_content,
};

const MAX_CARD_DEPTH: usize = 10;
const MAX_CARD_BLOCKS: usize = 240;
const MAX_CARD_ATTACHMENTS: usize = MAX_ATTACHMENTS_PER_MESSAGE;
const MAX_CARD_ACTIONS: usize = 50;
const MAX_CARD_FIELDS: usize = 64;
const MAX_TABLE_COLS: usize = 20;
const MAX_TABLE_ROWS: usize = 100;
const MAX_HEADER_TAGS: usize = 10;
const MAX_UPGRADE_STUB_CHARS: usize = 160;
const MAX_TEXT_DEPTH: usize = 12;
const MAX_ACTION_OPTIONS: usize = 50;
const MAX_URL_BYTES: usize = 2_048;
const MAX_FIELD_LABEL_CHARS: usize = 60;
const MAX_FIELD_VALUE_CHARS: usize = 240;
const MAX_CONTAINER_LABEL_CHARS: usize = 60;
const MIN_EPOCH_MS: i64 = 0;
const MAX_EPOCH_MS: i64 = 4_102_444_800_000;
const MAX_FENCE_INDENT: usize = 3;
const MIN_FENCE_LEN: usize = 3;
const DEFAULT_LOCALE_ORDER: [&str; 3] = ["zh_cn", "en_us", "ja_jp"];
const LARK_CALLBACK_PATH_FRAGMENT: &str = "/card/api/";

fn is_markdown_divider_line(line: &str) -> bool {
    let t = line.trim();
    t.chars().count() >= 3 && t.chars().all(|c| matches!(c, '-' | '*' | '_' | '─' | '—'))
}

/// Returns `true` when `text` is a Lark legacy-client upgrade downgrade notice rather than real card copy.
pub(crate) fn is_upgrade_stub(text: &str) -> bool {
    let lines: Vec<&str> =
        text.lines().map(str::trim).filter(|l| !l.is_empty() && !is_markdown_divider_line(l)).collect();
    !lines.is_empty() && lines.iter().all(|line| is_single_line_upgrade_stub(line))
}

fn is_single_line_upgrade_stub(line: &str) -> bool {
    const ZH_STUB_TARGETS: &[&str] = &[
        "此消息",
        "该消息",
        "该条消息",
        "这条消息",
        "该卡片",
        "此卡片",
        "该张卡片",
        "这张卡片",
        "此内容",
        "该内容",
        "查看消息",
        "查看卡片",
        "查看内容",
        "查看完整内容",
        "查看该消息",
        "查看此消息",
        "查看该卡片",
        "查看此卡片",
        "查看此内容",
        "查看该内容",
    ];
    let trimmed = line
        .trim()
        .trim_matches(|c| matches!(c, '[' | ']' | '【' | '】' | '(' | ')' | '（' | '）'))
        .trim()
        .trim_end_matches(['.', '!', '。', '！', '…', ',', '，', ';', '；'])
        .trim();
    if trimmed.is_empty() || trimmed.chars().count() > MAX_UPGRADE_STUB_CHARS {
        return false;
    }

    let ends_zh_target = |s: &str| ZH_STUB_TARGETS.iter().any(|t| s.ends_with(t));

    // Chinese Form 1: imperative upgrade/update prompt mentioning Lark/client/version ending with stub target.
    let zh_form1_prefix = ["请升级", "请更新", "升级至最新", "升级到最新", "更新至最新", "更新到最新"]
        .iter()
        .any(|p| trimmed.starts_with(p));
    let zh_client_ref = trimmed.contains("客户端")
        || trimmed.contains("最新版本")
        || trimmed.contains("最新版")
        || trimmed.contains("飞书")
        || trimmed.to_ascii_lowercase().contains("lark");
    if zh_form1_prefix && zh_client_ref && ends_zh_target(trimmed) {
        return true;
    }

    // Chinese Form 2: current-version unsupported statement (+ optional imperative upgrade clause).
    let zh_form2_prefix = ["当前版本", "您的当前版本", "该版本"].iter().any(|p| trimmed.starts_with(p));
    if zh_form2_prefix && (trimmed.contains("不支持") || trimmed.contains("暂不支持")) {
        let mut parts = trimmed.split(['，', ',', '。', '；', ';']).map(str::trim).filter(|s| !s.is_empty());
        if let Some(first) = parts.next()
            && ends_zh_target(first)
            && parts.all(|p| {
                p.starts_with("请升级") || p.starts_with("请更新") || p.starts_with("升级") || p.starts_with("更新")
            })
        {
            return true;
        }
    }

    // Japanese Forms 1 & 2.
    if trimmed.starts_with("最新バージョン")
        && (trimmed.contains("アップグレード") || trimmed.contains("更新"))
        && [
            "このメッセージを表示してください",
            "メッセージを表示してください",
            "このカードを表示してください",
            "このコンテンツを表示してください",
            "内容を表示してください",
            "このメッセージを表示",
            "このカードを表示",
            "このコンテンツを表示",
            "内容を表示",
        ]
        .iter()
        .any(|t| trimmed.ends_with(t))
    {
        return true;
    }
    if trimmed.starts_with("現在のバージョン")
        && ["表示できません", "サポートされていません", "対応していません"].iter().any(|e| trimmed.ends_with(e))
        && ["このメッセージ", "このカード", "このコンテンツ", "内容"].iter().any(|t| trimmed.contains(t))
    {
        return true;
    }

    let lower = trimmed.split_whitespace().collect::<Vec<_>>().join(" ").to_ascii_lowercase();

    // English Form 1: imperative upgrade prompt.
    let en_form1_prefix =
        ["please upgrade ", "please update ", "upgrade to ", "update to ", "upgrade your ", "update your "]
            .iter()
            .any(|p| lower.starts_with(p));
    let en_client_ref = lower.contains("latest version")
        || lower.contains("your app")
        || lower.contains("your client")
        || lower.contains("the client")
        || lower.contains("lark")
        || lower.contains("feishu");
    let en_form1_suffix = [
        "to view this message",
        "to view this card",
        "to view this content",
        "to view the message",
        "to view the card",
        "to view the content",
        "to view content",
        "to view full content",
        "to view the full content",
        "to see this message",
        "to see this card",
        "to see this content",
    ]
    .iter()
    .any(|s| lower.ends_with(s));
    if en_form1_prefix && en_client_ref && en_form1_suffix {
        return true;
    }

    // English Form 2: client/version does not support viewing this message/card/content.
    let en_form2_prefix =
        ["the current version ", "current version ", "your current version ", "your app ", "your client "]
            .iter()
            .any(|p| lower.starts_with(p));
    if en_form2_prefix && (lower.contains("does not support") || lower.contains("doesn't support")) {
        let mut parts = lower.split([',', '.', ';']).map(str::trim).filter(|s| !s.is_empty());
        if let Some(first) = parts.next()
            && [
                "this message",
                "this card",
                "this content",
                "viewing this message",
                "viewing this card",
                "viewing this content",
                "viewing content",
                "viewing the content",
                "viewing this interactive card",
            ]
            .iter()
            .any(|t| first.ends_with(t))
            && parts.all(|p| p.starts_with("please upgrade") || p.starts_with("please update"))
        {
            return true;
        }
    }

    // English Form 3: this message/card/content is not supported in the current version.
    if ["this message ", "this card ", "this content "].iter().any(|p| lower.starts_with(p)) {
        let mut parts = lower.split([',', '.', ';']).map(str::trim).filter(|s| !s.is_empty());
        if let Some(first) = parts.next()
            && (first.ends_with("not supported in the current version")
                || first.ends_with("not supported in current version"))
            && parts.all(|p| p.starts_with("please upgrade") || p.starts_with("please update"))
        {
            return true;
        }
    }

    false
}

fn is_forbidden_or_stub(s: &str) -> bool {
    is_forbidden_placeholder(s) || is_upgrade_stub(s)
}

/// Validates that a card URL is safe for external browser navigation and never leaks internal callbacks or credentials.
pub(crate) fn is_browsable_card_url(url: &str) -> bool {
    let trimmed = url.trim();
    if trimmed.is_empty()
        || trimmed.len() > MAX_URL_BYTES
        || trimmed.chars().any(|c| c.is_control() || c.is_whitespace())
    {
        return false;
    }
    if trimmed.starts_with("mailto:") {
        return url::Url::parse(trimmed).is_ok();
    }
    if !trimmed.starts_with("https://") && !trimmed.starts_with("http://") {
        return false;
    }
    let Ok(parsed) = url::Url::parse(trimmed) else {
        return false;
    };
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return false;
    }
    let Some(host) = parsed.host_str().filter(|h| !h.is_empty()) else {
        return false;
    };
    let lower_host = host.to_ascii_lowercase();
    let is_lark_host = ["feishu.cn", "larkoffice.com", "larksuite.com"]
        .iter()
        .any(|dom| lower_host == *dom || lower_host.ends_with(&format!(".{dom}")));
    if is_lark_host && parsed.path().to_ascii_lowercase().contains(LARK_CALLBACK_PATH_FRAGMENT) {
        return false;
    }
    true
}

/// Maps an inbound gateway [`Content`] of kind `"card"` into a platform-neutral `channel.v2` [`MessageContent`].
pub fn map_card_content(
    c: &Content,
    mentions: &[Mention],
    self_id: &str,
    native_url: Option<String>,
    platform_type: Option<String>,
) -> MessageContent {
    let mut header = extract_raw_card_header(c.raw.as_ref(), c.title.as_deref(), mentions);
    let mut builder = CardBuilder::new(c, mentions, self_id);

    if let Some(raw) = c.raw.as_ref().filter(|v| v.is_object()) {
        builder.mark_header_icon_used(raw);
        builder.walk_root(raw);
    }

    if builder.body.is_empty()
        && builder.fields.is_empty()
        && let Some(md) = c.markdown.as_deref().or(c.text.as_deref()).map(str::trim).filter(|s| !s.is_empty())
    {
        if is_forbidden_or_stub(md) {
            builder.had_downgrade_stub = true;
        } else {
            builder.push_plain_or_stub(md, false);
        }
    }

    builder.append_remaining_attachments();
    builder.append_remaining_actions();
    if let Some(raw) = c.raw.as_ref().filter(|v| v.is_object()) {
        builder.append_card_link_action(raw);
    }

    let footer = if let Some(ContentBlock::Footer { .. }) = builder.body.last() {
        match builder.body.pop() {
            Some(ContentBlock::Footer { inlines }) if !inlines.is_empty() => Some(inlines),
            _ => None,
        }
    } else {
        None
    };

    if header.is_none()
        && let Some(title) = c.title.as_deref().map(str::trim).filter(|s| !s.is_empty() && !is_forbidden_or_stub(s))
    {
        header = Some(CardHeader { title: title.to_string(), subtitle: None, tone: CardTone::Neutral });
    }

    let has_content =
        !builder.body.is_empty() || !builder.fields.is_empty() || !builder.actions.is_empty() || footer.is_some();

    if header.is_none() && !has_content {
        return unsupported_content(
            platform_type.as_deref().unwrap_or("feishu_card"),
            UnsupportedCategory::Card,
            c.title.as_deref().map(str::trim).filter(|s| !s.is_empty() && !is_forbidden_or_stub(s)).map(str::to_string),
            c.summary
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty() && !is_forbidden_or_stub(s))
                .map(str::to_string)
                .or_else(|| extract_raw_config_summary(c.raw.as_ref(), mentions)),
            native_url,
        );
    }

    let fallback_had_stub = c.markdown.as_deref().or(c.text.as_deref()).is_some_and(|s| is_upgrade_stub(s.trim()));
    let fidelity = if !has_content && (c.raw_omitted || builder.had_downgrade_stub || fallback_had_stub) {
        ContentFidelity::SummaryOnly
    } else {
        ContentFidelity::Full
    };

    let card = SemanticCard { header, body: builder.body, fields: builder.fields, actions: builder.actions, footer };

    MessageContent::from_blocks(
        vec![ContentBlock::Card { card }],
        ContentProvenance {
            fidelity,
            native_url,
            platform_type: platform_type.or_else(|| Some("interactive".to_string())),
        },
    )
}

// ---------------------------------------------------------------------------
// Header extraction
// ---------------------------------------------------------------------------

fn parse_card_tone(raw: Option<&str>) -> CardTone {
    match raw.map(|s| s.trim().to_ascii_lowercase()).as_deref() {
        Some("danger" | "red" | "carmine") => CardTone::Danger,
        Some("warn" | "warning" | "orange" | "yellow") => CardTone::Warn,
        Some("success" | "green" | "turquoise" | "lime") => CardTone::Success,
        Some("info" | "blue" | "indigo" | "wathet" | "purple" | "violet") => CardTone::Info,
        _ => CardTone::Neutral,
    }
}

fn props_of(v: &Value) -> &Value {
    if v.get("property").is_some_and(Value::is_object) { &v["property"] } else { v }
}

fn norm_locale(s: &str) -> String {
    s.trim().replace('-', "_").to_ascii_lowercase()
}

fn pick_i18n_entry(map: &Map<String, Value>) -> Option<&Value> {
    for want in DEFAULT_LOCALE_ORDER {
        if let Some((_, v)) = map.iter().find(|(k, _)| norm_locale(k) == want) {
            return Some(v);
        }
    }
    let mut keys: Vec<&String> = map.keys().collect();
    keys.sort();
    keys.into_iter().find_map(|k| map.get(k))
}

fn extract_raw_text(val: &Value, mentions: &[Mention], depth: usize) -> String {
    if depth > MAX_TEXT_DEPTH {
        return String::new();
    }
    match val {
        Value::String(s) => s.trim().to_string(),
        Value::Number(n) => n.to_string(),
        Value::Array(items) => items
            .iter()
            .map(|x| extract_raw_text(x, mentions, depth + 1))
            .filter(|s| !s.is_empty())
            .collect::<Vec<_>>()
            .join(""),
        Value::Object(obj) => {
            if obj.get("property").is_some_and(Value::is_object) {
                return extract_raw_text(&obj["property"], mentions, depth + 1);
            }
            if let Some(tag) = obj.get("tag").and_then(Value::as_str) {
                let tag_lower = tag.to_ascii_lowercase();
                if tag_lower == "at" {
                    let uid = obj
                        .get("userID")
                        .or_else(|| obj.get("user_id"))
                        .or_else(|| obj.get("id"))
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    if uid.eq_ignore_ascii_case("all") {
                        return "@all".to_string();
                    }
                    if uid.eq_ignore_ascii_case("here") {
                        return "@here".to_string();
                    }
                    if let Some(name) = mentions.iter().find(|m| m.user == uid).and_then(|m| m.name.as_deref())
                        && !name.trim().is_empty()
                    {
                        return format!("@{}", name.trim());
                    }
                    if let Some(content) =
                        obj.get("content").and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty())
                    {
                        return if content.starts_with('@') { content.to_string() } else { format!("@{content}") };
                    }
                    if !uid.is_empty() {
                        return format!("@{uid}");
                    }
                } else if tag_lower == "at_all" {
                    return "@all".to_string();
                } else if matches!(tag_lower.as_str(), "text_tag" | "number_tag")
                    && let Some(t) = obj.get("text")
                {
                    let inner = extract_raw_text(t, mentions, depth + 1);
                    if !inner.is_empty() {
                        return inner;
                    }
                }
            }
            if let Some(i18n) = obj
                .get("i18nContent")
                .or_else(|| obj.get("i18n_content"))
                .or_else(|| obj.get("i18n"))
                .and_then(Value::as_object)
                && let Some(chosen) = pick_i18n_entry(i18n)
            {
                let s = extract_raw_text(chosen, mentions, depth + 1);
                if !s.is_empty() {
                    return s;
                }
            }
            for key in ["content", "text", "label", "title", "placeholder"] {
                if let Some(sub) = obj.get(key) {
                    let s = extract_raw_text(sub, mentions, depth + 1);
                    if !s.is_empty() {
                        return s;
                    }
                }
            }
            if let Some(i18n_el) =
                obj.get("i18nElements").or_else(|| obj.get("i18n_elements")).and_then(Value::as_object)
                && let Some(chosen) = pick_i18n_entry(i18n_el)
            {
                let s = extract_raw_text(chosen, mentions, depth + 1);
                if !s.is_empty() {
                    return s;
                }
            }
            if let Some(elems) = obj.get("elements").and_then(Value::as_array) {
                let s: String = elems.iter().map(|e| extract_raw_text(e, mentions, depth + 1)).collect();
                return s.trim().to_string();
            }
            String::new()
        }
        _ => String::new(),
    }
}

fn non_empty_object(v: &Value) -> bool {
    v.as_object().is_some_and(|o| !o.is_empty())
}

fn select_body_value(obj: &Map<String, Value>) -> Option<&Value> {
    obj.get("newBody").filter(|v| non_empty_object(v)).or_else(|| obj.get("body").filter(|v| non_empty_object(v)))
}

fn element_children(p: &Value) -> &[Value] {
    if let Some(i18n) = p.get("i18nElements").or_else(|| p.get("i18n_elements")).and_then(Value::as_object)
        && let Some(arr) = pick_i18n_entry(i18n).and_then(Value::as_array)
        && !arr.is_empty()
    {
        return arr.as_slice();
    }
    p.get("elements").and_then(Value::as_array).map(Vec::as_slice).unwrap_or(&[])
}

fn find_body_card_header(root: &Map<String, Value>) -> Option<&Value> {
    let body = select_body_value(root)?;
    element_children(props_of(body))
        .iter()
        .find(|el| el.get("tag").and_then(Value::as_str).is_some_and(|t| t.eq_ignore_ascii_case("card_header")))
}

fn find_raw_header_object(root: &Map<String, Value>) -> Option<&Value> {
    root.get("header")
        .filter(|v| v.is_object())
        .or_else(|| {
            root.get("i18n_header")
                .or_else(|| root.get("i18nHeader"))
                .and_then(Value::as_object)
                .and_then(pick_i18n_entry)
                .filter(|v| v.is_object())
        })
        .or_else(|| find_body_card_header(root))
}

fn extract_raw_config_summary(raw: Option<&Value>, mentions: &[Mention]) -> Option<String> {
    let root = raw?.as_object()?;
    let cfg = root.get("config").and_then(Value::as_object)?;
    let sum = cfg.get("summary")?;
    let text = extract_raw_text(sum, mentions, 0);
    (!text.is_empty() && !is_forbidden_or_stub(&text)).then_some(text)
}

fn extract_raw_card_link_url(raw: &Value) -> Option<String> {
    let root = raw.as_object()?;
    let link = root.get("card_link").or_else(|| root.get("cardLink"))?;
    if let Some(s) = link.as_str().filter(|u| is_browsable_card_url(u)) {
        return Some(s.trim().to_string());
    }
    let obj = props_of(link).as_object()?;
    for key in ["pc_url", "pcUrl", "url", "default_url", "defaultUrl", "ios_url", "iosUrl", "android_url", "androidUrl"]
    {
        if let Some(u) = obj.get(key).and_then(Value::as_str).filter(|u| is_browsable_card_url(u)) {
            return Some(u.trim().to_string());
        }
    }
    None
}

fn extract_slot_scalar(val: &Value) -> Option<String> {
    match val {
        Value::String(s) => {
            let t = s.trim();
            (!t.is_empty()).then(|| t.to_string())
        }
        Value::Number(n) => n.as_u64().map(|u| u.to_string()).or_else(|| n.as_i64().map(|i| i.to_string())),
        _ => None,
    }
}

fn extract_nested_image_key_rec(val: &Value, depth: usize) -> Option<String> {
    if depth > 4 {
        return None;
    }
    match val {
        Value::String(s) => {
            let t = s.trim();
            (!t.is_empty()).then(|| t.to_string())
        }
        Value::Object(obj) => {
            for field in ["image_key", "img_key", "imgKey", "token"] {
                if let Some(s) = obj.get(field).and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty()) {
                    return Some(s.to_string());
                }
            }
            pick_i18n_entry(obj).and_then(|sub| extract_nested_image_key_rec(sub, depth + 1))
        }
        _ => None,
    }
}

fn extract_image_lookup_keys(v: &Value) -> Vec<String> {
    let mut out = Vec::new();
    let mut push_unique = |k: String| {
        if !k.is_empty() && !out.contains(&k) {
            out.push(k);
        }
    };
    let props = props_of(v);
    let scopes: [&Value; 2] = if std::ptr::eq(props, v) { [props, props] } else { [props, v] };
    let scope_count = if std::ptr::eq(props, v) { 1 } else { 2 };

    // Slot IDs first (`property.imageID` / `imageId` / `image_id` + i18n variants).
    for scope in &scopes[..scope_count] {
        let Some(obj) = scope.as_object() else { continue };
        for field in ["imageID", "imageId", "image_id"] {
            if let Some(id) = obj.get(field).and_then(extract_slot_scalar) {
                push_unique(id);
            }
        }
        for i18n_field in ["i18nImageID", "i18nImageId", "i18n_image_id"] {
            if let Some(i18n) = obj.get(i18n_field).and_then(Value::as_object)
                && let Some(id) = pick_i18n_entry(i18n).and_then(extract_slot_scalar)
            {
                push_unique(id);
            }
        }
    }

    // Image keys (`img_key`, `imgKey`, `image_key`, `imageKey`, `token` + i18n variants).
    for scope in &scopes[..scope_count] {
        let Some(obj) = scope.as_object() else { continue };
        for field in ["img_key", "imgKey", "image_key", "imageKey", "token"] {
            if let Some(k) = obj.get(field).and_then(|val| extract_nested_image_key_rec(val, 0)) {
                push_unique(k);
            }
        }
        for i18n_field in ["i18n_img_key", "i18nImgKey", "i18n_image_key", "i18nImageKey"] {
            if let Some(i18n) = obj.get(i18n_field).and_then(Value::as_object)
                && let Some(k) = pick_i18n_entry(i18n).and_then(|val| extract_nested_image_key_rec(val, 0))
            {
                push_unique(k);
            }
        }
    }

    out
}

fn extract_raw_card_header(
    raw: Option<&Value>,
    fallback_title: Option<&str>,
    mentions: &[Mention],
) -> Option<CardHeader> {
    let root = raw?.as_object()?;
    let header_val = find_raw_header_object(root);

    let Some(h) = header_val else {
        let title = root
            .get("title")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty() && !is_forbidden_or_stub(s))
            .map(str::to_string)?;
        return Some(CardHeader { title, subtitle: None, tone: CardTone::Neutral });
    };

    let hp = props_of(h);
    let hp_obj = hp.as_object()?;
    let title = ["title", "main_title", "mainTitle"]
        .into_iter()
        .find_map(|k| {
            hp_obj
                .get(k)
                .map(|v| extract_raw_text(v, mentions, 0))
                .filter(|s| !s.is_empty() && !is_forbidden_or_stub(s))
        })
        .or_else(|| {
            hp_obj
                .get("i18n_title")
                .or_else(|| hp_obj.get("i18nTitle"))
                .and_then(Value::as_object)
                .and_then(pick_i18n_entry)
                .map(|v| extract_raw_text(v, mentions, 0))
                .filter(|s| !s.is_empty() && !is_forbidden_or_stub(s))
        })
        .or_else(|| {
            fallback_title.map(str::trim).filter(|s| !s.is_empty() && !is_forbidden_or_stub(s)).map(str::to_string)
        })?;

    let mut sub_parts = Vec::new();
    if let Some(sub) = hp_obj
        .get("subtitle")
        .or_else(|| hp_obj.get("subTitle"))
        .or_else(|| {
            hp_obj
                .get("i18n_subtitle")
                .or_else(|| hp_obj.get("i18nSubtitle"))
                .and_then(Value::as_object)
                .and_then(pick_i18n_entry)
        })
        .map(|v| extract_raw_text(v, mentions, 0))
        .filter(|s| !s.is_empty() && !is_forbidden_or_stub(s))
    {
        sub_parts.push(sub);
    }

    let raw_tags = hp_obj
        .get("textTagList")
        .or_else(|| hp_obj.get("text_tag_list"))
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .or_else(|| {
            hp_obj
                .get("i18nTextTagList")
                .or_else(|| hp_obj.get("i18n_text_tag_list"))
                .and_then(Value::as_object)
                .and_then(pick_i18n_entry)
                .and_then(Value::as_array)
                .map(Vec::as_slice)
        })
        .unwrap_or(&[]);

    for tag in raw_tags.iter().take(MAX_HEADER_TAGS) {
        let tp = props_of(tag);
        let label = tp
            .get("text")
            .map(|v| extract_raw_text(v, mentions, 0))
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| extract_raw_text(tp, mentions, 0));
        if !label.is_empty() && !is_forbidden_or_stub(&label) && !sub_parts.contains(&label) {
            sub_parts.push(label);
        }
    }

    let subtitle = (!sub_parts.is_empty()).then(|| sub_parts.join(" · "));
    let tone = parse_card_tone(hp_obj.get("template").or_else(|| hp_obj.get("style")).and_then(Value::as_str));
    Some(CardHeader { title, subtitle, tone })
}

// ---------------------------------------------------------------------------
// Card Markdown tag normalizer + GFM pipe-table parser
// ---------------------------------------------------------------------------

fn find_ascii_tag_close(s: &str, tag_name: &str) -> Option<(usize, usize)> {
    let bytes = s.as_bytes();
    let needle = format!("</{tag_name}>");
    let nlen = needle.len();
    for i in 0..=bytes.len().saturating_sub(nlen) {
        if s.is_char_boundary(i) && s.is_char_boundary(i + nlen) && s[i..i + nlen].eq_ignore_ascii_case(&needle) {
            return Some((i, i + nlen));
        }
    }
    None
}

fn parse_tag_attrs(attrs: &str) -> Vec<(&str, &str)> {
    let mut out = Vec::new();
    let mut pos = 0usize;
    let len = attrs.len();
    while pos < len {
        // Skip whitespace and self-closing slashes before the next attribute name.
        while pos < len {
            let ch = attrs[pos..].chars().next().expect("pos < len");
            if ch.is_ascii_whitespace() || ch == '/' {
                pos += ch.len_utf8();
            } else {
                break;
            }
        }
        if pos >= len {
            break;
        }
        let name_start = pos;
        while pos < len {
            let ch = attrs[pos..].chars().next().expect("pos < len");
            if ch.is_ascii_whitespace() || ch == '=' || ch == '/' || ch == '>' {
                break;
            }
            pos += ch.len_utf8();
        }
        let name = &attrs[name_start..pos];
        if name.is_empty() {
            if let Some(ch) = attrs[pos..].chars().next() {
                pos += ch.len_utf8();
            }
            continue;
        }
        while pos < len {
            let ch = attrs[pos..].chars().next().expect("pos < len");
            if ch.is_ascii_whitespace() {
                pos += ch.len_utf8();
            } else {
                break;
            }
        }
        let mut val = "";
        if pos < len && attrs[pos..].starts_with('=') {
            pos += 1;
            while pos < len {
                let ch = attrs[pos..].chars().next().expect("pos < len");
                if ch.is_ascii_whitespace() {
                    pos += ch.len_utf8();
                } else {
                    break;
                }
            }
            if pos < len {
                let first = attrs[pos..].chars().next().expect("pos < len");
                if first == '"' || first == '\'' {
                    pos += 1;
                    let val_start = pos;
                    while pos < len {
                        let ch = attrs[pos..].chars().next().expect("pos < len");
                        if ch == first {
                            break;
                        }
                        pos += ch.len_utf8();
                    }
                    val = attrs[val_start..pos].trim();
                    if pos < len && attrs[pos..].starts_with(first) {
                        pos += 1;
                    }
                } else {
                    let val_start = pos;
                    while pos < len {
                        let ch = attrs[pos..].chars().next().expect("pos < len");
                        if ch.is_ascii_whitespace() || ch == '>' || (ch == '/' && attrs[pos + 1..].starts_with('>')) {
                            break;
                        }
                        pos += ch.len_utf8();
                    }
                    val = attrs[val_start..pos].trim();
                }
            }
        }
        out.push((name, val));
    }
    out
}

fn find_attr_value(attrs: &str, keys: &[&str]) -> Option<String> {
    let parsed = parse_tag_attrs(attrs);
    for key in keys {
        if let Some((_, val)) = parsed.iter().find(|(name, val)| name.eq_ignore_ascii_case(key) && !val.is_empty()) {
            return Some((*val).to_string());
        }
    }
    None
}

fn strip_tag_only(tag: &str, name: &str) -> bool {
    let lower = tag.to_ascii_lowercase();
    lower == format!("<{name}>") || lower == format!("</{name}>") || lower.starts_with(&format!("<{name} "))
}

fn format_epoch_ms_utc(ms: i64) -> Option<String> {
    if !(MIN_EPOCH_MS..=MAX_EPOCH_MS).contains(&ms) {
        return None;
    }
    let secs = ms.div_euclid(1000);
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    let hour = rem / 3_600;
    let min = (rem % 3_600) / 60;

    // Howard Hinnant's `civil_from_days` algorithm (UTC proleptic Gregorian).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = y + i64::from(m <= 2);
    Some(format!("{y:04}-{m:02}-{d:02} {hour:02}:{min:02} UTC"))
}

/// Normalizes Feishu Card Markdown pseudo-HTML tags (`<br>`, `<hr>`, `<at>`, `<a>`/`<link>`, `<font>`,
/// `<text_tag>`, `<number_tag>`, `<local_datetime>`, `<person>`, `<b>`, `<i>`, `<s>`, `<u>`) into clean Markdown
/// understood by `parse_markdown_blocks` + `parse_inlines_with_mentions`.
fn normalize_card_markdown(input: &str, mentions: &[Mention]) -> String {
    normalize_card_markdown_depth(input, mentions, 0)
}

fn find_inline_code_span_end(s: &str, start: usize) -> Option<usize> {
    let bytes = s.as_bytes();
    if bytes.get(start) != Some(&b'`') {
        return None;
    }
    let mut pos = start;
    while bytes.get(pos) == Some(&b'`') {
        pos += 1;
    }
    let open_len = pos - start;
    let line_end = s[pos..].find('\n').map_or(s.len(), |rel| pos + rel);
    while pos < line_end {
        if bytes[pos] == b'`' {
            let run_start = pos;
            while pos < line_end && bytes[pos] == b'`' {
                pos += 1;
            }
            if pos - run_start == open_len {
                return Some(pos);
            }
        } else {
            pos += 1;
        }
    }
    None
}

fn find_fenced_code_block_span(s: &str, start: usize) -> Option<(usize, bool)> {
    let bytes = s.as_bytes();
    if start > 0 && bytes[start - 1] != b'\n' {
        return None;
    }
    let mut pos = start;
    let mut spaces = 0usize;
    while spaces < MAX_FENCE_INDENT && bytes.get(pos) == Some(&b' ') {
        pos += 1;
        spaces += 1;
    }
    let fence_byte = *bytes.get(pos)?;
    if fence_byte != b'`' && fence_byte != b'~' {
        return None;
    }
    let fence_start = pos;
    while bytes.get(pos) == Some(&fence_byte) {
        pos += 1;
    }
    let open_len = pos - fence_start;
    if open_len < MIN_FENCE_LEN {
        return None;
    }
    let open_line_end = s[pos..].find('\n').map_or(s.len(), |rel| pos + rel);
    if fence_byte == b'`' && bytes[pos..open_line_end].contains(&b'`') {
        return None;
    }
    if open_line_end >= s.len() {
        return Some((s.len(), false));
    }
    let mut line_start = open_line_end + 1;
    while line_start <= s.len() {
        let line_end = s[line_start..].find('\n').map_or(s.len(), |rel| line_start + rel);
        let mut p = line_start;
        let mut indent = 0usize;
        while indent < MAX_FENCE_INDENT && p < line_end && bytes[p] == b' ' {
            p += 1;
            indent += 1;
        }
        let close_start = p;
        while p < line_end && bytes[p] == fence_byte {
            p += 1;
        }
        if p - close_start >= open_len && bytes[p..line_end].iter().all(|b| matches!(b, b' ' | b'\t' | b'\r')) {
            return Some((line_end, true));
        }
        if line_end == s.len() {
            break;
        }
        line_start = line_end + 1;
    }
    Some((s.len(), false))
}

fn normalize_card_markdown_depth(input: &str, mentions: &[Mention], depth: usize) -> String {
    if depth >= MAX_TEXT_DEPTH {
        return input.to_string();
    }
    let mut out = String::with_capacity(input.len());
    let mut i = 0usize;

    while i < input.len() {
        // Preserve fenced code blocks (` ``` ` / `~~~`) and variable-length inline code spans verbatim.
        if let Some((end, _closed)) = find_fenced_code_block_span(input, i) {
            out.push_str(&input[i..end]);
            i = end;
            continue;
        }
        if input.as_bytes()[i] == b'`'
            && let Some(end) = find_inline_code_span_end(input, i)
        {
            out.push_str(&input[i..end]);
            i = end;
            continue;
        }

        if input.as_bytes()[i] != b'<' {
            let ch = input[i..].chars().next().expect("valid utf-8 boundary");
            out.push(ch);
            i += ch.len_utf8();
            if matches!(ch, '。' | '！' | '？')
                || (ch == '.' && out.len() >= 2 && {
                    let prev = out[..out.len() - 1].chars().next_back();
                    prev.is_some_and(|p| !p.is_ascii() || p == ')')
                })
            {
                let rem = &input[i..];
                let after_spaces = rem.trim_start_matches(' ');
                let hashes = after_spaces.bytes().take_while(|&b| b == b'#').count();
                if (1..=6).contains(&hashes) && after_spaces[hashes..].starts_with(' ') {
                    out.push_str("\n\n");
                    i += rem.len() - after_spaces.len();
                }
            }
            continue;
        }
        let rest = &input[i..];
        let Some(gt) = rest.find('>') else {
            out.push_str(rest);
            break;
        };
        let tag_raw = &rest[..=gt];
        let tag_lower = tag_raw.to_ascii_lowercase();
        let after_gt = i + gt + 1;

        if tag_lower == "<br>" || tag_lower == "<br/>" || tag_lower == "<br />" {
            out.push('\n');
            i = after_gt;
            continue;
        }
        if tag_lower == "<hr>" || tag_lower == "<hr/>" || tag_lower == "<hr />" {
            out.push_str("\n---\n");
            i = after_gt;
            continue;
        }
        if tag_lower == "<at>" || tag_lower.starts_with("<at ") {
            let self_closing = tag_raw.ends_with("/>");
            let attrs = tag_raw.trim_end_matches("/>").trim_end_matches('>');
            let (next_i, inner) = if !self_closing
                && let Some((close_rel, close_end_rel)) = find_ascii_tag_close(&input[after_gt..], "at")
            {
                (after_gt + close_end_rel, input[after_gt..after_gt + close_rel].trim())
            } else {
                (after_gt, "")
            };
            let raw_uid =
                find_attr_value(attrs, &["user_id", "id", "ids", "email"]).unwrap_or_else(|| "unknown".into());
            if raw_uid.contains(',') {
                let mut first = true;
                for part in raw_uid.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                    if !first {
                        out.push(' ');
                    }
                    first = false;
                    if part.eq_ignore_ascii_case("all") {
                        out.push_str("@all");
                    } else if part.eq_ignore_ascii_case("here") {
                        out.push_str("@here");
                    } else {
                        out.push_str(&format!("<at user_id=\"{part}\">{inner}</at>"));
                    }
                }
            } else if raw_uid.eq_ignore_ascii_case("all") {
                out.push_str("@all");
            } else if raw_uid.eq_ignore_ascii_case("here") {
                out.push_str("@here");
            } else {
                out.push_str(&format!("<at user_id=\"{raw_uid}\">{inner}</at>"));
            }
            i = next_i;
            continue;
        }
        let link_tag = if tag_lower == "<link>" || tag_lower.starts_with("<link ") {
            Some("link")
        } else if tag_lower == "<a>" || tag_lower.starts_with("<a ") {
            Some("a")
        } else {
            None
        };
        if let Some(tname) = link_tag {
            let self_closing = tag_raw.ends_with("/>");
            let attrs = tag_raw.trim_end_matches("/>").trim_end_matches('>');
            let (next_i, raw_inner) = if !self_closing
                && let Some((close_rel, close_end_rel)) = find_ascii_tag_close(&input[after_gt..], tname)
            {
                (after_gt + close_end_rel, input[after_gt..after_gt + close_rel].trim())
            } else {
                (after_gt, "")
            };
            let norm_inner = if raw_inner.is_empty() {
                String::new()
            } else {
                normalize_card_markdown_depth(raw_inner, mentions, depth + 1)
            };
            let inner = norm_inner.trim();
            let url = find_attr_value(attrs, &["pc_url", "url", "href"]);
            if let Some(u) = url.as_deref().filter(|u| is_browsable_card_url(u)) {
                let label = if inner.is_empty() { u } else { inner };
                out.push_str(&format!("[{label}]({u})"));
            } else {
                out.push_str(inner);
            }
            i = next_i;
            continue;
        }
        if tag_lower == "<local_datetime>" || tag_lower.starts_with("<local_datetime ") {
            let self_closing = tag_raw.ends_with("/>");
            let attrs = tag_raw.trim_end_matches("/>").trim_end_matches('>');
            let (next_i, raw_inner) = if !self_closing
                && let Some((close_rel, close_end_rel)) = find_ascii_tag_close(&input[after_gt..], "local_datetime")
            {
                (after_gt + close_end_rel, input[after_gt..after_gt + close_rel].trim())
            } else {
                (after_gt, "")
            };
            let norm_inner = if raw_inner.is_empty() {
                String::new()
            } else {
                normalize_card_markdown_depth(raw_inner, mentions, depth + 1)
            };
            if !norm_inner.trim().is_empty() {
                out.push_str(norm_inner.trim());
            } else if let Some(formatted) = find_attr_value(attrs, &["millisecond", "ms", "timestamp"])
                .and_then(|s| s.parse::<i64>().ok())
                .and_then(format_epoch_ms_utc)
            {
                out.push_str(&formatted);
            }
            i = next_i;
            continue;
        }
        if tag_lower.starts_with("<person ") || tag_lower == "<person>" {
            let self_closing = tag_raw.ends_with("/>");
            let attrs = tag_raw.trim_end_matches("/>").trim_end_matches('>');
            let (next_i, inner) = if !self_closing
                && let Some((close_rel, close_end_rel)) = find_ascii_tag_close(&input[after_gt..], "person")
            {
                (after_gt + close_end_rel, input[after_gt..after_gt + close_rel].trim())
            } else {
                (after_gt, "")
            };
            if !inner.is_empty() {
                out.push_str(inner);
            } else if let Some(id) = find_attr_value(attrs, &["id", "user_id"]) {
                let name = mentions.iter().find(|m| m.user == id).and_then(|m| m.name.as_deref()).unwrap_or(&id);
                out.push_str(name.trim());
            }
            i = next_i;
            continue;
        }
        if let Some((open_name, md_wrap)) = [
            ("b", Some("**")),
            ("strong", Some("**")),
            ("i", Some("*")),
            ("em", Some("*")),
            ("s", Some("~~")),
            ("del", Some("~~")),
            ("text_tag", Some("`")),
            ("number_tag", Some("`")),
        ]
        .into_iter()
        .find(|(n, _)| tag_lower == format!("<{n}>") || tag_lower.starts_with(&format!("<{n} ")))
            && let Some((close_rel, close_end_rel)) = find_ascii_tag_close(&input[after_gt..], open_name)
        {
            let attrs = tag_raw.trim_end_matches("/>").trim_end_matches('>');
            let inner = normalize_card_markdown_depth(&input[after_gt..after_gt + close_rel], mentions, depth + 1);
            let trimmed = inner.trim();
            if !trimmed.is_empty() {
                if md_wrap == Some("`") {
                    let clean = trimmed.replace('`', "");
                    if !clean.is_empty() {
                        let tag_url = (open_name == "number_tag")
                            .then(|| find_attr_value(attrs, &["pc_url", "url", "href"]))
                            .flatten();
                        if let Some(u) = tag_url.as_deref().filter(|u| is_browsable_card_url(u)) {
                            out.push_str(&format!("[`{clean}`]({u})"));
                        } else {
                            out.push('`');
                            out.push_str(&clean);
                            out.push('`');
                        }
                    }
                } else if !trimmed.contains('\n')
                    && let Some(w) = md_wrap
                {
                    out.push_str(w);
                    out.push_str(trimmed);
                    out.push_str(w);
                } else {
                    out.push_str(trimmed);
                }
            }
            i = after_gt + close_end_rel;
            continue;
        }
        if ["font", "u", "span", "local_datetime"].into_iter().any(|n| strip_tag_only(tag_raw, n)) {
            i = after_gt;
            continue;
        }

        out.push('<');
        i += 1;
    }

    out
}

fn is_pipe_table_separator(line: &str) -> bool {
    let trimmed = line.trim();
    if !trimmed.contains('|') || !trimmed.contains('-') {
        return false;
    }
    trimmed.trim_matches('|').split('|').all(|cell| {
        let c = cell.trim();
        !c.is_empty() && c.bytes().all(|b| matches!(b, b'-' | b':' | b' ')) && c.contains('-')
    })
}

fn split_pipe_cells(line: &str) -> Vec<String> {
    let mut trimmed = line.trim();
    if let Some(rest) = trimmed.strip_prefix('|') {
        trimmed = rest;
    }
    if trimmed.ends_with('|') && !trimmed.ends_with("\\|") {
        trimmed = &trimmed[..trimmed.len() - 1];
    }
    let mut cells = Vec::new();
    let mut cur = String::new();
    let mut chars = trimmed.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\\' && chars.peek() == Some(&'|') {
            cur.push('|');
            chars.next();
        } else if ch == '|' {
            cells.push(cur.trim().to_string());
            cur.clear();
        } else {
            cur.push(ch);
        }
    }
    cells.push(cur.trim().to_string());
    cells.into_iter().take(MAX_TABLE_COLS).collect()
}

fn table_row_paragraph(cells: &[(&str, String)], mentions: &[Mention], self_id: &str) -> Option<ContentBlock> {
    let mut inlines = Vec::new();
    let mut added = 0usize;
    for (header, value) in cells {
        let v = value.trim();
        if v.is_empty() {
            continue;
        }
        if added > 0 {
            inlines.push(InlineNode::text(" · "));
        }
        let h = header.trim();
        if !h.is_empty() {
            inlines.push(InlineNode::styled(TextStyleFlags::NONE.bold(), vec![InlineNode::text(format!("{h}："))]));
        }
        inlines.extend(parse_inlines_with_mentions(&normalize_card_markdown(v, mentions), mentions, self_id));
        added += 1;
    }
    (!inlines.is_empty()).then_some(ContentBlock::Paragraph { inlines })
}

fn parse_card_markdown_blocks(input: &str, mentions: &[Mention], self_id: &str) -> Vec<ContentBlock> {
    let normalized = normalize_card_markdown(input, mentions);
    let lines: Vec<&str> = normalized.lines().collect();
    let mut out = Vec::new();
    let mut chunk_lines: Vec<&str> = Vec::new();
    let mut i = 0usize;

    let flush_chunk = |chunk: &mut Vec<&str>, out: &mut Vec<ContentBlock>| {
        if !chunk.is_empty() {
            let text = chunk.join("\n");
            out.extend(parse_markdown_blocks(&text, mentions, self_id));
            chunk.clear();
        }
    };

    while i < lines.len() {
        let line = lines[i];
        if i + 1 < lines.len() && line.contains('|') && is_pipe_table_separator(lines[i + 1]) {
            let headers = split_pipe_cells(line);
            if !headers.is_empty() {
                flush_chunk(&mut chunk_lines, &mut out);
                i += 2;
                let mut rows_items = Vec::new();
                while i < lines.len() && rows_items.len() < MAX_TABLE_ROWS {
                    let row_line = lines[i].trim();
                    if row_line.is_empty() || !row_line.contains('|') {
                        break;
                    }
                    let row_cells = split_pipe_cells(row_line);
                    let paired: Vec<(&str, String)> = headers
                        .iter()
                        .enumerate()
                        .filter_map(|(idx, h)| row_cells.get(idx).map(|v| (h.as_str(), v.clone())))
                        .collect();
                    if let Some(p) = table_row_paragraph(&paired, mentions, self_id) {
                        rows_items.push(vec![p]);
                    }
                    i += 1;
                }
                if !rows_items.is_empty() {
                    out.push(ContentBlock::List { ordered: false, start: 1, items: rows_items });
                }
                continue;
            }
        }
        chunk_lines.push(line);
        i += 1;
    }
    flush_chunk(&mut chunk_lines, &mut out);
    out
}

// ---------------------------------------------------------------------------
// Card element walker
// ---------------------------------------------------------------------------

struct CardBuilder<'a> {
    content: &'a Content,
    mentions: &'a [Mention],
    self_id: &'a str,
    att_by_key: HashMap<String, &'a GwAttachment>,
    used_assets: HashSet<String>,
    used_action_keys: HashSet<String>,
    body: Vec<ContentBlock>,
    fields: Vec<CardField>,
    actions: Vec<CardAction>,
    block_budget: usize,
    attachment_count: usize,
    action_seq: usize,
    had_downgrade_stub: bool,
}

impl<'a> CardBuilder<'a> {
    fn new(content: &'a Content, mentions: &'a [Mention], self_id: &'a str) -> Self {
        let mut att_by_key = HashMap::new();
        for att in &content.attachments {
            if let Some(k) = att.key.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                att_by_key.entry(k.to_string()).or_insert(att);
            }
            for alias in &att.aliases {
                let k = alias.trim();
                if !k.is_empty() {
                    att_by_key.entry(k.to_string()).or_insert(att);
                }
            }
        }
        Self {
            content,
            mentions,
            self_id,
            att_by_key,
            used_assets: HashSet::new(),
            used_action_keys: HashSet::new(),
            body: Vec::new(),
            fields: Vec::new(),
            actions: Vec::new(),
            block_budget: MAX_CARD_BLOCKS,
            attachment_count: 0,
            action_seq: 0,
            had_downgrade_stub: false,
        }
    }

    fn count_blocks_and_attachments(block: &ContentBlock) -> (usize, usize) {
        match block {
            ContentBlock::List { items, .. } => {
                let mut total = 1;
                let mut atts = 0;
                for item in items {
                    for sub in item {
                        let (b, a) = Self::count_blocks_and_attachments(sub);
                        total += b;
                        atts += a;
                    }
                }
                (total, atts)
            }
            ContentBlock::BlockQuote { blocks } => {
                let mut total = 1;
                let mut atts = 0;
                for sub in blocks {
                    let (b, a) = Self::count_blocks_and_attachments(sub);
                    total += b;
                    atts += a;
                }
                (total, atts)
            }
            ContentBlock::Attachment { .. } => (1, 1),
            _ => (1, 0),
        }
    }

    fn push_block(&mut self, block: ContentBlock) -> bool {
        let (cost, atts) = Self::count_blocks_and_attachments(&block);
        if cost > self.block_budget || self.attachment_count + atts > MAX_CARD_ATTACHMENTS {
            return false;
        }
        self.block_budget -= cost;
        self.attachment_count += atts;
        self.body.push(block);
        true
    }

    fn push_body_blocks(&mut self, blocks: Vec<ContentBlock>) {
        for block in blocks {
            if !self.push_block(block) {
                break;
            }
        }
    }

    fn push_field(&mut self, label: impl Into<String>, value: impl Into<String>, short: bool) {
        if self.fields.len() < MAX_CARD_FIELDS {
            self.fields.push(CardField { label: label.into(), value: value.into(), short });
        }
    }

    fn push_action(&mut self, action: CardAction) {
        if self.actions.len() < MAX_CARD_ACTIONS {
            self.actions.push(action);
        }
    }

    fn mark_header_icon_used(&mut self, raw: &Value) {
        let Some(root) = raw.as_object() else { return };
        let Some(header) = find_raw_header_object(root) else { return };
        let hp = props_of(header);
        for key in ["icon", "ud_icon", "udIcon"] {
            if let Some(icon_val) = hp.get(key) {
                for img_key in extract_image_lookup_keys(icon_val) {
                    if let Some(att) = self.att_by_key.get(&img_key).copied()
                        && let Some(mapped) = map_gw_attachment(att)
                    {
                        self.used_assets.insert(mapped.asset_id.as_str().to_string());
                    }
                }
            }
        }
    }

    fn append_card_link_action(&mut self, raw: &Value) {
        let Some(url) = extract_raw_card_link_url(raw) else { return };
        let already_present =
            self.actions.iter().any(|a| matches!(a, CardAction::Link { url: existing, .. } if existing == &url));
        if !already_present {
            self.push_action(CardAction::Link { label: "Open card".to_string(), url });
        }
    }

    fn can_hoist_fields(&self) -> bool {
        !self.body.iter().any(|b| matches!(b, ContentBlock::Attachment { .. } | ContentBlock::List { .. }))
    }

    fn push_plain_or_stub(&mut self, text: &str, as_footer: bool) {
        let trimmed = text.trim();
        if trimmed.is_empty() {
            return;
        }
        if is_forbidden_or_stub(trimmed) {
            self.had_downgrade_stub = true;
            return;
        }
        if as_footer {
            let inlines = parse_inlines_with_mentions(
                &normalize_card_markdown(trimmed, self.mentions),
                self.mentions,
                self.self_id,
            );
            if !inlines.is_empty() {
                self.push_block(ContentBlock::Footer { inlines });
            }
            return;
        }
        if self.att_by_key.is_empty() {
            let blocks = parse_card_markdown_blocks(trimmed, self.mentions, self.self_id);
            self.push_body_blocks(blocks);
            return;
        }

        // Bind inline `![alt](img_key)` refs matched against `c.attachments` (`key`/`aliases`) in order.
        let mut seg_start = 0usize;
        let mut i = 0usize;
        while i < trimmed.len() {
            if let Some((end, _closed)) = find_fenced_code_block_span(trimmed, i) {
                i = end;
                continue;
            }
            if trimmed.as_bytes()[i] == b'`'
                && let Some(end) = find_inline_code_span_end(trimmed, i)
            {
                i = end;
                continue;
            }
            if trimmed.as_bytes()[i] == b'!'
                && trimmed.as_bytes().get(i + 1) == Some(&b'[')
                && let Some((end_pos, alt, key)) = parse_inline_asset_image(&trimmed[i..])
                && self.att_by_key.contains_key(key)
            {
                let before = trimmed[seg_start..i].trim();
                if !before.is_empty() {
                    let blocks = parse_card_markdown_blocks(before, self.mentions, self.self_id);
                    self.push_body_blocks(blocks);
                }
                let caption = (!alt.is_empty() && !is_forbidden_or_stub(alt)).then(|| alt.to_string());
                self.emit_image_by_key(key, caption);
                i += end_pos;
                seg_start = i;
                continue;
            }
            let ch = trimmed[i..].chars().next().expect("valid utf-8 boundary");
            i += ch.len_utf8();
        }
        let tail = trimmed[seg_start..].trim();
        if !tail.is_empty() {
            let blocks = parse_card_markdown_blocks(tail, self.mentions, self.self_id);
            self.push_body_blocks(blocks);
        }
    }

    fn next_action_id(&mut self, raw: Option<&str>) -> ActionId {
        self.action_seq += 1;
        if let Some(id) = raw.map(str::trim).filter(|s| !s.is_empty() && is_valid_opaque_id(s)) {
            ActionId::from(id)
        } else {
            ActionId::from(format!("card_act_{}", self.action_seq))
        }
    }

    fn walk_root(&mut self, root: &Value) {
        if let Some(b) = root.as_object().and_then(select_body_value) {
            self.walk_element(b, 0);
            return;
        }
        if let Some(elems) = root.get("elements").and_then(Value::as_array) {
            if !elems.is_empty() && elems.iter().all(Value::is_array) {
                self.walk_flattened_elements(elems, 0);
            } else {
                self.walk_elements(elems, 0);
            }
            return;
        }
        if let Some(i18n_elems) =
            root.get("i18n_elements").or_else(|| root.get("i18nElements")).and_then(Value::as_object)
            && let Some(elems) = pick_i18n_entry(i18n_elems).and_then(Value::as_array)
        {
            self.walk_elements(elems, 0);
        }
    }

    fn node_elements<'v>(&self, p: &'v Value) -> &'v [Value] {
        element_children(p)
    }

    fn walk_flattened_elements(&mut self, rows: &[Value], depth: usize) {
        for row in rows {
            let Some(items) = row.as_array() else { continue };
            let mut row_inlines = Vec::new();
            let mut handled_row_as_widgets = true;
            for item in items {
                let tag = item.get("tag").and_then(Value::as_str).unwrap_or_default().to_ascii_lowercase();
                if matches!(tag.as_str(), "text" | "plain_text" | "lark_md" | "a" | "link" | "at" | "emotion") {
                    handled_row_as_widgets = false;
                    let mut piece = self.inline_node_inlines(item, depth + 1);
                    row_inlines.append(&mut piece);
                } else {
                    if !row_inlines.is_empty() {
                        let flushed = std::mem::take(&mut row_inlines);
                        if !inlines_are_stub(&flushed) {
                            self.push_block(ContentBlock::Paragraph { inlines: flushed });
                        } else {
                            self.had_downgrade_stub = true;
                        }
                    }
                    self.walk_element(item, depth + 1);
                }
            }
            if !handled_row_as_widgets && !row_inlines.is_empty() {
                if !inlines_are_stub(&row_inlines) {
                    self.push_block(ContentBlock::Paragraph { inlines: row_inlines });
                } else {
                    self.had_downgrade_stub = true;
                }
            }
        }
    }

    fn walk_elements(&mut self, elems: &[Value], depth: usize) {
        if depth > MAX_CARD_DEPTH || self.block_budget == 0 {
            return;
        }
        for elem in elems {
            if self.block_budget == 0 {
                break;
            }
            self.walk_element(elem, depth);
        }
    }

    fn walk_element(&mut self, elem: &Value, depth: usize) {
        if depth > MAX_CARD_DEPTH || self.block_budget == 0 {
            return;
        }
        let Some(obj) = elem.as_object() else {
            if let Some(s) = elem.as_str() {
                self.push_plain_or_stub(s, false);
            }
            return;
        };
        let p = props_of(elem);
        let tag = obj.get("tag").and_then(Value::as_str).unwrap_or_default().to_ascii_lowercase();
        let elems = self.node_elements(p);

        match tag.as_str() {
            "" => {
                if let Some(b) = select_body_value(obj) {
                    self.walk_element(b, depth + 1);
                } else if !elems.is_empty() {
                    self.walk_elements(elems, depth + 1);
                } else {
                    let s = extract_raw_text(p, self.mentions, 0);
                    self.push_plain_or_stub(&s, false);
                }
            }
            "body" | "column" | "repeat" | "form" => self.walk_elements(elems, depth + 1),
            "interactive_container" => {
                if let Some(url) = self.resolve_element_url(p) {
                    let label = p
                        .get("title")
                        .or_else(|| p.get("text"))
                        .or_else(|| p.get("tooltip"))
                        .map(|v| extract_raw_text(v, self.mentions, 0))
                        .filter(|s| !s.is_empty() && !is_forbidden_or_stub(s))
                        .or_else(|| {
                            (!elems.is_empty())
                                .then(|| self.collect_inline_text(elems, depth + 1))
                                .map(|s| s.trim().to_string())
                                .filter(|s| !s.is_empty() && s.chars().count() <= MAX_CONTAINER_LABEL_CHARS)
                        })
                        .unwrap_or_else(|| "Open link".to_string());
                    self.push_action(CardAction::Link { label, url });
                }
                self.walk_elements(elems, depth + 1);
            }
            "column_set" => self.handle_column_set(p, depth + 1),
            "collapsible_panel" => self.handle_collapsible_panel(p, elems, depth + 1),
            "div" => self.handle_div(p, elems, depth + 1),
            "heading" => {
                let level = p.get("level").and_then(Value::as_u64).unwrap_or(2).clamp(1, 6) as u8;
                let inlines = if !elems.is_empty() {
                    self.collect_inline_nodes(elems, depth + 1)
                } else {
                    let raw = extract_raw_text(p, self.mentions, 0);
                    if raw.is_empty() || is_forbidden_or_stub(&raw) {
                        Vec::new()
                    } else {
                        parse_inlines_with_mentions(
                            &normalize_card_markdown(&raw, self.mentions),
                            self.mentions,
                            self.self_id,
                        )
                    }
                };
                if !inlines.is_empty() {
                    self.push_block(ContentBlock::Heading { level, inlines });
                }
            }
            "markdown" | "lark_md" | "markdown_v1" => self.handle_markdown(obj, p, elems, depth + 1),
            "plain_text" | "text" => {
                let s = if !elems.is_empty() { String::new() } else { extract_raw_text(p, self.mentions, 0) };
                if !elems.is_empty() {
                    let inlines = self.collect_inline_nodes(elems, depth + 1);
                    if !inlines.is_empty() {
                        if inlines_are_stub(&inlines) {
                            self.had_downgrade_stub = true;
                        } else {
                            self.push_block(ContentBlock::Paragraph { inlines });
                        }
                    }
                } else if tag == "plain_text" {
                    let trimmed = s.trim();
                    if !trimmed.is_empty() {
                        if is_forbidden_or_stub(trimmed) {
                            self.had_downgrade_stub = true;
                        } else {
                            let inlines = vec![InlineNode::text(trimmed)];
                            if is_notation_style(p) {
                                self.push_block(ContentBlock::Footer { inlines });
                            } else {
                                self.push_block(ContentBlock::Paragraph { inlines });
                            }
                        }
                    }
                } else {
                    self.push_plain_or_stub(&s, is_notation_style(p));
                }
            }
            "note" => {
                let inlines = if !elems.is_empty() {
                    self.collect_note_inlines(elems, depth + 1)
                } else {
                    let raw = extract_raw_text(p, self.mentions, 0);
                    parse_inlines_with_mentions(
                        &normalize_card_markdown(&raw, self.mentions),
                        self.mentions,
                        self.self_id,
                    )
                };
                if !inlines.is_empty() {
                    if inlines_are_stub(&inlines) {
                        self.had_downgrade_stub = true;
                    } else {
                        self.push_block(ContentBlock::Footer { inlines });
                    }
                }
            }
            "hr" => {
                self.push_block(ContentBlock::Divider);
            }
            "blockquote" => self.handle_blockquote(elems, depth + 1),
            "list" => self.handle_list(p, depth + 1),
            "code_block" => self.handle_code_block(p),
            "table" => self.handle_table(p),
            "img" | "image" => self.handle_image(elem),
            "img_combination" => {
                let list = p
                    .get("img_list")
                    .or_else(|| p.get("imgList"))
                    .and_then(Value::as_array)
                    .map(Vec::as_slice)
                    .unwrap_or(&[]);
                for item in list {
                    if let Some(k) = extract_slot_scalar(item) {
                        self.emit_image_by_key(&k, None);
                    } else {
                        self.handle_image(item);
                    }
                }
            }
            "button" => self.handle_button(p),
            "action" | "actions" => {
                let items = p
                    .get("actions")
                    .or_else(|| p.get("elements"))
                    .and_then(Value::as_array)
                    .map(Vec::as_slice)
                    .unwrap_or(&[]);
                self.walk_elements(items, depth + 1);
            }
            "select_static"
            | "multi_select_static"
            | "select_person"
            | "multi_select_person"
            | "overflow"
            | "select_img" => self.handle_select(p),
            "checker" => {
                let checked = p.get("checked").and_then(Value::as_bool).unwrap_or(false);
                let label = p
                    .get("text")
                    .map(|v| extract_raw_text(v, self.mentions, 0))
                    .filter(|s| !s.is_empty())
                    .unwrap_or_else(|| extract_raw_text(p, self.mentions, 0));
                if !label.is_empty() && !is_forbidden_or_stub(&label) {
                    let prefix = if checked { "☑ " } else { "☐ " };
                    let inlines = parse_inlines_with_mentions(
                        &format!("{prefix}{}", normalize_card_markdown(&label, self.mentions)),
                        self.mentions,
                        self.self_id,
                    );
                    if !inlines.is_empty() {
                        self.push_block(ContentBlock::Paragraph { inlines });
                    }
                }
            }
            "chart" => {
                let parsed_spec;
                let spec = match p.get("chart_spec").or_else(|| p.get("chartSpec")) {
                    Some(Value::String(s)) => {
                        parsed_spec = serde_json::from_str::<Value>(s).ok();
                        parsed_spec.as_ref()
                    }
                    other => other,
                };
                let chart_title = spec
                    .and_then(|c| c.get("title"))
                    .map(|t| {
                        t.as_str()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(str::to_string)
                            .unwrap_or_else(|| extract_raw_text(t, self.mentions, 0))
                    })
                    .filter(|s| !s.is_empty() && !is_forbidden_or_stub(s));
                let label = match chart_title {
                    Some(t) => format!("Chart: {t}"),
                    None => "Chart".to_string(),
                };
                self.push_plain_or_stub(&label, true);
            }
            "markdown_table" => {
                if p.get("columns").is_some_and(Value::is_array) && p.get("rows").is_some_and(Value::is_array) {
                    self.handle_table(p);
                } else {
                    self.handle_markdown_table(p);
                }
            }
            "input" | "date_picker" | "picker_date" | "picker_time" | "picker_datetime" => {
                let text = p
                    .get("label")
                    .or_else(|| p.get("placeholder"))
                    .map(|v| extract_raw_text(v, self.mentions, 0))
                    .filter(|s| !s.is_empty())
                    .unwrap_or_default();
                self.push_plain_or_stub(&text, true);
            }
            "person" | "person_v1" | "person_list" | "at" | "at_all" | "a" | "link" | "code_span" | "text_tag"
            | "number_tag" | "emoji" | "local_datetime" => {
                let inlines = self.inline_node_inlines(elem, depth + 1);
                if !inlines.is_empty() && !inlines_are_stub(&inlines) {
                    self.push_block(ContentBlock::Paragraph { inlines });
                }
            }
            "fallback_text" | "markdown_fallback" => {
                let text = p
                    .get("text")
                    .map(|v| extract_raw_text(v, self.mentions, 0))
                    .filter(|s| !s.is_empty())
                    .or_else(|| (!elems.is_empty()).then(|| self.collect_inline_text(elems, depth + 1)))
                    .unwrap_or_else(|| extract_raw_text(p, self.mentions, 0));
                if is_upgrade_stub(text.trim()) {
                    self.had_downgrade_stub = true;
                } else {
                    self.push_plain_or_stub(&text, false);
                }
            }
            "markdown_emphasis" | "markdown_font" => {
                let inlines = self.collect_inline_nodes(elems, depth + 1);
                if !inlines.is_empty() {
                    self.push_block(ContentBlock::Paragraph { inlines });
                } else {
                    let s = extract_raw_text(p, self.mentions, 0);
                    self.push_plain_or_stub(&s, false);
                }
            }
            "br" | "card_header" | "custom_icon" | "standard_icon" => {}
            _ => {
                if !elems.is_empty() {
                    self.walk_elements(elems, depth + 1);
                } else {
                    let s = extract_raw_text(p, self.mentions, 0);
                    if is_upgrade_stub(s.trim()) {
                        self.had_downgrade_stub = true;
                    } else {
                        self.push_plain_or_stub(&s, false);
                    }
                }
            }
        }
    }

    fn handle_markdown(&mut self, obj: &Map<String, Value>, p: &Value, elems: &[Value], depth: usize) {
        if !elems.is_empty() {
            let inlines = self.collect_inline_nodes(elems, depth + 1);
            if !inlines.is_empty() {
                if inlines_are_stub(&inlines) {
                    self.had_downgrade_stub = true;
                } else {
                    self.push_block(ContentBlock::Paragraph { inlines });
                }
                return;
            }
        }
        let raw = extract_raw_text(p, self.mentions, 0);
        if !raw.is_empty() {
            self.push_plain_or_stub(&raw, false);
        } else if let Some(fb) = obj.get("fallback").or_else(|| p.get("fallback")) {
            let fb_text = extract_raw_text(fb, self.mentions, 0);
            if is_upgrade_stub(fb_text.trim()) {
                self.had_downgrade_stub = true;
            } else {
                self.push_plain_or_stub(&fb_text, false);
            }
        }
    }

    fn handle_div(&mut self, p: &Value, elems: &[Value], depth: usize) {
        if let Some(t) = p.get("text").filter(|v| !v.is_null()) {
            let raw = extract_raw_text(t, self.mentions, 0);
            let trimmed = raw.trim();
            if is_plain_text_node(t) {
                if !trimmed.is_empty() {
                    if is_forbidden_or_stub(trimmed) {
                        self.had_downgrade_stub = true;
                    } else {
                        let inlines = vec![InlineNode::text(trimmed)];
                        if is_notation_style(props_of(t)) {
                            self.push_block(ContentBlock::Footer { inlines });
                        } else {
                            self.push_block(ContentBlock::Paragraph { inlines });
                        }
                    }
                }
            } else {
                self.push_plain_or_stub(&raw, is_notation_style(props_of(t)));
            }
        }
        if let Some(fields) = p.get("fields").and_then(Value::as_array) {
            let allow_hoist = self.can_hoist_fields();
            for f in fields {
                let fp = props_of(f);
                let is_short =
                    fp.get("is_short").or_else(|| fp.get("isShort")).and_then(Value::as_bool).unwrap_or(false);
                let Some(ft) = fp.get("text") else { continue };
                let raw = extract_raw_text(ft, self.mentions, 0);
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    continue;
                }
                if is_forbidden_or_stub(trimmed) {
                    self.had_downgrade_stub = true;
                    continue;
                }
                let is_literal = is_plain_text_node(ft);
                let normalized =
                    if is_literal { trimmed.to_string() } else { normalize_card_markdown(trimmed, self.mentions) };
                let norm_trimmed = normalized.trim();
                let inlines = if is_literal {
                    vec![InlineNode::text(trimmed)]
                } else {
                    parse_inlines_with_mentions(norm_trimmed, self.mentions, self.self_id)
                };
                if allow_hoist
                    && is_short
                    && !inlines_have_interactive(&inlines)
                    && let Some((label, value)) = split_key_value_text(norm_trimmed)
                {
                    self.push_field(label, value, true);
                } else if allow_hoist
                    && !inlines_have_interactive(&inlines)
                    && let Some((label, value)) = split_key_value_pair(norm_trimmed)
                {
                    self.push_field(label, value, false);
                } else if !inlines.is_empty() {
                    self.push_block(ContentBlock::Paragraph { inlines });
                }
            }
        }
        if !elems.is_empty() {
            self.walk_elements(elems, depth + 1);
        }
        if let Some(extra) = p.get("extra").filter(|v| v.is_object()) {
            self.walk_element(extra, depth + 1);
        }
    }

    fn handle_column_set(&mut self, p: &Value, depth: usize) {
        let cols = p.get("columns").and_then(Value::as_array).map(Vec::as_slice).unwrap_or(&[]);
        let mut parsed_cols: Vec<CardBuilder<'a>> = Vec::new();
        let mut running_assets = self.used_assets.clone();
        let mut running_action_keys = self.used_action_keys.clone();
        let mut running_attachments = self.attachment_count;

        for col in cols {
            let cp = props_of(col);
            let sub_elems = self.node_elements(cp);
            if sub_elems.is_empty() {
                continue;
            }
            let mut sub = CardBuilder::new(self.content, self.mentions, self.self_id);
            sub.used_assets = std::mem::take(&mut running_assets);
            sub.used_action_keys = std::mem::take(&mut running_action_keys);
            sub.action_seq = self.action_seq;
            sub.attachment_count = running_attachments;
            sub.block_budget = self.block_budget;
            sub.walk_elements(sub_elems, depth + 1);
            self.action_seq = sub.action_seq;
            running_assets = std::mem::take(&mut sub.used_assets);
            running_action_keys = std::mem::take(&mut sub.used_action_keys);
            running_attachments = sub.attachment_count;
            if sub.body.is_empty() && sub.fields.is_empty() && sub.actions.is_empty() {
                self.had_downgrade_stub |= sub.had_downgrade_stub;
                continue;
            }
            parsed_cols.push(sub);
        }
        self.used_assets = running_assets;
        self.used_action_keys = running_action_keys;

        if parsed_cols.is_empty() {
            return;
        }

        // All non-empty columns contain only actions -> merge cleanly into card actions row.
        if parsed_cols.iter().all(|c| c.body.is_empty() && c.fields.is_empty() && !c.actions.is_empty()) {
            for col in parsed_cols {
                for act in col.actions {
                    self.push_action(act);
                }
            }
            return;
        }

        // >= 2 concise plain key/value columns -> render as a clean 2-col CardField grid,
        // unless rich attachment/list content precedes this column_set (keep visual flow intact).
        if parsed_cols.len() >= 2 && self.can_hoist_fields() {
            let mut kv_pairs = Vec::with_capacity(parsed_cols.len());
            for col in &parsed_cols {
                if let Some(pair) = col_as_plain_field(col) {
                    kv_pairs.push(pair);
                } else {
                    kv_pairs.clear();
                    break;
                }
            }
            if !kv_pairs.is_empty() {
                for (label, value) in kv_pairs {
                    self.push_field(label, value, true);
                }
                return;
            }
        }

        for col in parsed_cols {
            self.had_downgrade_stub |= col.had_downgrade_stub;
            self.push_body_blocks(col.body);
            for f in col.fields {
                self.push_field(f.label, f.value, f.short);
            }
            for act in col.actions {
                self.push_action(act);
            }
        }
    }

    fn handle_collapsible_panel(&mut self, p: &Value, elems: &[Value], depth: usize) {
        if let Some(h_title) = p
            .get("header")
            .and_then(|h| props_of(h).get("title"))
            .map(|t| extract_raw_text(t, self.mentions, 0))
            .filter(|s| !s.is_empty() && !is_forbidden_or_stub(s))
        {
            let inlines = parse_inlines_with_mentions(
                &normalize_card_markdown(&h_title, self.mentions),
                self.mentions,
                self.self_id,
            );
            if !inlines.is_empty() {
                self.push_block(ContentBlock::Heading { level: 4, inlines });
            }
        }
        if elems.is_empty() {
            return;
        }
        let mut sub = CardBuilder::new(self.content, self.mentions, self.self_id);
        sub.used_assets = self.used_assets.clone();
        sub.action_seq = self.action_seq;
        sub.attachment_count = self.attachment_count;
        sub.block_budget = self.block_budget;
        sub.walk_elements(elems, depth + 1);
        self.action_seq = sub.action_seq;
        self.used_assets.extend(sub.used_assets);
        self.used_action_keys.extend(sub.used_action_keys);
        self.had_downgrade_stub |= sub.had_downgrade_stub;

        let sub_cost: usize = sub.body.iter().map(|b| Self::count_blocks_and_attachments(b).0).sum();
        if !sub.body.is_empty() {
            if depth + 2 <= MAX_CARD_DEPTH && sub_cost < self.block_budget {
                self.push_block(ContentBlock::BlockQuote { blocks: sub.body });
            } else {
                self.push_body_blocks(sub.body);
            }
        }
        for f in sub.fields {
            self.push_field(f.label, f.value, f.short);
        }
        for act in sub.actions {
            self.push_action(act);
        }
    }

    fn handle_blockquote(&mut self, elems: &[Value], depth: usize) {
        if elems.is_empty() {
            return;
        }
        let mut sub = CardBuilder::new(self.content, self.mentions, self.self_id);
        sub.used_assets = self.used_assets.clone();
        sub.action_seq = self.action_seq;
        sub.attachment_count = self.attachment_count;
        sub.block_budget = self.block_budget;
        sub.walk_elements(elems, depth + 1);
        self.action_seq = sub.action_seq;
        self.used_assets.extend(sub.used_assets);
        self.used_action_keys.extend(sub.used_action_keys);
        self.had_downgrade_stub |= sub.had_downgrade_stub;
        if !sub.body.is_empty() {
            let cost: usize = 1 + sub.body.iter().map(|b| Self::count_blocks_and_attachments(b).0).sum::<usize>();
            if cost <= self.block_budget {
                self.push_block(ContentBlock::BlockQuote { blocks: sub.body });
            } else {
                self.push_body_blocks(sub.body);
            }
        }
        for f in sub.fields {
            self.push_field(f.label, f.value, f.short);
        }
        for act in sub.actions {
            self.push_action(act);
        }
    }

    fn handle_list(&mut self, p: &Value, depth: usize) {
        let raw_items = p.get("items").and_then(Value::as_array).map(Vec::as_slice).unwrap_or(&[]);
        if raw_items.is_empty() {
            return;
        }
        let ordered = raw_items.first().and_then(|v| v.get("type")).and_then(Value::as_str).is_some_and(|t| t == "ol");
        let mut items = Vec::new();
        for item in raw_items {
            let elems = self.node_elements(props_of(item));
            let inlines = self.collect_inline_nodes(elems, depth + 1);
            if !inlines.is_empty() {
                items.push(vec![ContentBlock::Paragraph { inlines }]);
            }
        }
        if !items.is_empty() {
            self.push_block(ContentBlock::List { ordered, start: 1, items });
        }
    }

    fn handle_code_block(&mut self, p: &Value) {
        let language =
            p.get("language").and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty()).map(str::to_string);
        let code = if let Some(lines) = p.get("contents").and_then(Value::as_array) {
            lines
                .iter()
                .map(|line| {
                    line.as_object()
                        .and_then(|lo| lo.get("contents"))
                        .and_then(Value::as_array)
                        .map(|toks| {
                            toks.iter()
                                .filter_map(|t| t.as_object().and_then(|o| o.get("content")).and_then(Value::as_str))
                                .collect::<String>()
                        })
                        .unwrap_or_default()
                        .trim_end_matches(['\r', '\n'])
                        .to_string()
                })
                .collect::<Vec<_>>()
                .join("\n")
        } else {
            p.get("content").and_then(Value::as_str).unwrap_or_default().to_string()
        };
        if !code.trim().is_empty() {
            self.push_block(ContentBlock::CodeBlock { language, code });
        }
    }

    fn handle_table(&mut self, p: &Value) {
        let cols = p.get("columns").and_then(Value::as_array).map(Vec::as_slice).unwrap_or(&[]);
        let col_specs: Vec<(String, String, String)> = cols
            .iter()
            .take(MAX_TABLE_COLS)
            .filter_map(|c| {
                let co = props_of(c).as_object()?;
                let name = co.get("name").and_then(Value::as_str).unwrap_or_default().to_string();
                let display = co
                    .get("displayName")
                    .or_else(|| co.get("display_name"))
                    .map(|v| extract_raw_text(v, self.mentions, 0))
                    .filter(|s| !s.is_empty())
                    .unwrap_or_else(|| name.clone());
                let data_type = co
                    .get("data_type")
                    .or_else(|| co.get("dataType"))
                    .and_then(Value::as_str)
                    .map(|s| s.trim().to_ascii_lowercase())
                    .unwrap_or_default();
                (!name.is_empty() || !display.is_empty()).then_some((name, display, data_type))
            })
            .collect();
        if col_specs.is_empty() {
            return;
        }

        let rows = p.get("rows").and_then(Value::as_array).map(Vec::as_slice).unwrap_or(&[]);
        let mut items = Vec::new();
        for row in rows.iter().take(MAX_TABLE_ROWS) {
            let Some(ro) = row.as_object() else { continue };
            let mut paired = Vec::with_capacity(col_specs.len());
            for (name, display, data_type) in &col_specs {
                let Some(val) = ro.get(name) else { continue };
                let inner = val.as_object().and_then(|o| o.get("data")).unwrap_or(val);
                let cell = format_table_cell(inner, data_type, self.mentions);
                if !cell.is_empty() {
                    paired.push((display.as_str(), cell));
                }
            }
            if let Some(para) = table_row_paragraph(&paired, self.mentions, self.self_id) {
                items.push(vec![para]);
            }
        }
        if !items.is_empty() {
            self.push_block(ContentBlock::List { ordered: false, start: 1, items });
        }
    }

    fn handle_markdown_table(&mut self, p: &Value) {
        let headers: Vec<String> = p
            .get("headers")
            .or_else(|| p.get("header"))
            .and_then(Value::as_array)
            .map(|arr| arr.iter().take(MAX_TABLE_COLS).map(|h| extract_raw_text(h, self.mentions, 0)).collect())
            .unwrap_or_default();
        let rows = p.get("rows").and_then(Value::as_array).map(Vec::as_slice).unwrap_or(&[]);
        if headers.is_empty() || rows.is_empty() {
            return;
        }
        let mut items = Vec::new();
        for row in rows.iter().take(MAX_TABLE_ROWS) {
            let Some(cells) = row.as_array() else { continue };
            let paired: Vec<(&str, String)> = headers
                .iter()
                .enumerate()
                .filter_map(|(idx, h)| {
                    cells
                        .get(idx)
                        .map(|c| (h.as_str(), extract_raw_text(c, self.mentions, 0)))
                        .filter(|(_, v)| !v.is_empty())
                })
                .collect();
            if let Some(para) = table_row_paragraph(&paired, self.mentions, self.self_id) {
                items.push(vec![para]);
            }
        }
        if !items.is_empty() {
            self.push_block(ContentBlock::List { ordered: false, start: 1, items });
        }
    }

    fn emit_image_by_key(&mut self, key: &str, alt: Option<String>) -> bool {
        let trimmed = key.trim();
        if trimmed.is_empty() {
            return false;
        }
        let Some(att) = self.att_by_key.get(trimmed).copied() else {
            return false;
        };
        let Some(mut mapped) = map_gw_attachment(att) else {
            return false;
        };
        let asset_id = mapped.asset_id.as_str().to_string();
        if self.used_assets.contains(&asset_id) {
            return true;
        }
        if let Some(cap) = alt {
            mapped.caption = Some(cap);
        }
        if self.push_block(ContentBlock::Attachment { attachment: mapped }) {
            self.used_assets.insert(asset_id);
        }
        true
    }

    fn handle_image(&mut self, elem: &Value) {
        let p = props_of(elem);
        let alt = p
            .get("alt")
            .or_else(|| p.get("title"))
            .or_else(|| elem.get("alt"))
            .or_else(|| elem.get("title"))
            .map(|v| extract_raw_text(v, self.mentions, 0))
            .filter(|s| !s.is_empty() && !is_forbidden_or_stub(s));

        for k in extract_image_lookup_keys(elem) {
            if self.emit_image_by_key(&k, alt.clone()) {
                return;
            }
        }
        if let Some(label) = alt {
            self.push_plain_or_stub(&label, true);
        }
    }

    fn handle_button(&mut self, p: &Value) {
        let label = p
            .get("text")
            .map(|v| extract_raw_text(v, self.mentions, 0))
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| extract_raw_text(p, self.mentions, 0));
        let clean_label = if label.is_empty() || is_forbidden_or_stub(&label) { "Action".to_string() } else { label };
        let disabled = p.get("disabled").and_then(Value::as_bool).unwrap_or(false);
        let style = match p.get("type").and_then(Value::as_str).map(str::trim).unwrap_or_default() {
            "primary" | "primary_filled" | "primary_text" | "laser" => CardActionStyle::Primary,
            "danger" | "danger_filled" | "danger_text" => CardActionStyle::Danger,
            _ => CardActionStyle::Default,
        };
        let resolved_url = self.resolve_element_url(p);

        if let Some(url) = resolved_url.filter(|_| !disabled) {
            self.push_action(CardAction::Link { label: clean_label, url });
        } else {
            let raw_id = ["action_id", "actionID", "actionId", "element_id", "name"]
                .into_iter()
                .find_map(|k| p.get(k).and_then(Value::as_str));
            let action_id = self.next_action_id(raw_id);
            self.push_action(CardAction::Button { action_id, label: clean_label, style, disabled });
        }
    }

    fn handle_select(&mut self, p: &Value) {
        let placeholder = p
            .get("placeholder")
            .map(|v| extract_raw_text(v, self.mentions, 0))
            .filter(|s| !s.is_empty() && !is_forbidden_or_stub(s));
        let options = p
            .get("options")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .take(MAX_ACTION_OPTIONS)
                    .filter_map(|o| {
                        let op = props_of(o);
                        let label = op
                            .get("text")
                            .map(|v| extract_raw_text(v, self.mentions, 0))
                            .filter(|s| !s.is_empty())
                            .unwrap_or_else(|| extract_raw_text(op, self.mentions, 0));
                        let value = op
                            .get("value")
                            .and_then(Value::as_str)
                            .map(str::to_string)
                            .unwrap_or_else(|| label.clone());
                        (!label.is_empty() || !value.is_empty()).then_some(CardSelectOption { value, label })
                    })
                    .collect()
            })
            .unwrap_or_default();
        let raw_id = ["action_id", "actionID", "actionId", "element_id", "name"]
            .into_iter()
            .find_map(|k| p.get(k).and_then(Value::as_str));
        let action_id = self.next_action_id(raw_id);
        self.push_action(CardAction::Select { action_id, placeholder, options });
    }

    fn resolve_element_url(&mut self, p: &Value) -> Option<String> {
        // Always mark mapped `c.actions` keys consumed so suppressed `/card/api/` callbacks don't stay orphaned.
        let mut mapped_action_url = None;
        for key in ["action_id", "actionID", "actionId", "element_id", "name"] {
            if let Some(aid) = p.get(key).and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty())
                && let Some(gw_act) = self.content.actions.get(aid)
            {
                self.used_action_keys.insert(aid.to_string());
                if mapped_action_url.is_none() {
                    mapped_action_url =
                        gw_act.url.as_deref().map(str::trim).filter(|u| is_browsable_card_url(u)).map(str::to_string);
                }
            }
        }

        if let Some(behaviors) = p.get("behaviors").and_then(Value::as_array) {
            for b in behaviors {
                if b.get("type").and_then(Value::as_str) == Some("open_url") {
                    for k in ["pc_url", "pcUrl", "default_url", "defaultUrl", "url", "ios_url", "android_url"] {
                        if let Some(u) = b.get(k).and_then(Value::as_str).filter(|u| is_browsable_card_url(u)) {
                            return Some(u.trim().to_string());
                        }
                    }
                }
            }
        }
        if let Some(mu) = p.get("multi_url").or_else(|| p.get("multiUrl")).and_then(Value::as_object) {
            for k in ["pc_url", "pcUrl", "url", "ios_url", "iosUrl", "android_url", "androidUrl"] {
                if let Some(u) = mu.get(k).and_then(Value::as_str).filter(|u| is_browsable_card_url(u)) {
                    return Some(u.trim().to_string());
                }
            }
        }
        if let Some(u) = p.get("url") {
            if let Some(s) = u.as_str().filter(|s| is_browsable_card_url(s)) {
                return Some(s.trim().to_string());
            }
            if let Some(uo) = u.as_object() {
                for k in ["pc_url", "url", "web", "common"] {
                    if let Some(s) = uo.get(k).and_then(Value::as_str).filter(|s| is_browsable_card_url(s)) {
                        return Some(s.trim().to_string());
                    }
                }
            }
        }
        mapped_action_url
    }

    fn inline_node_inlines(&self, elem: &Value, depth: usize) -> Vec<InlineNode> {
        if depth > MAX_CARD_DEPTH {
            return Vec::new();
        }
        let Some(obj) = elem.as_object() else {
            return Vec::new();
        };
        let p = props_of(elem);
        let tag = obj.get("tag").and_then(Value::as_str).unwrap_or_default().to_ascii_lowercase();
        let sub_elems = self.node_elements(p);

        match tag.as_str() {
            "at" => {
                let uid = p
                    .get("userID")
                    .or_else(|| p.get("user_id"))
                    .or_else(|| p.get("id"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .unwrap_or("");
                if uid.eq_ignore_ascii_case("all") {
                    return vec![InlineNode::Mention { target: MentionTarget::All }];
                }
                if uid.eq_ignore_ascii_case("here") {
                    return vec![InlineNode::Mention { target: MentionTarget::Here }];
                }
                let raw_name = extract_raw_text(p, self.mentions, 0);
                let resolved = self
                    .mentions
                    .iter()
                    .find(|m| m.user == uid)
                    .and_then(|m| m.name.as_deref())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
                    .or_else(|| (!raw_name.is_empty()).then_some(raw_name.trim_start_matches('@').to_string()))
                    .unwrap_or_else(|| uid.to_string());
                let safe_id = if is_valid_opaque_id(uid) { uid } else { "unknown" };
                vec![InlineNode::mention_user(PrincipalRef::human(safe_id, resolved), uid == self.self_id)]
            }
            "at_all" => vec![InlineNode::Mention { target: MentionTarget::All }],
            "emoji" => {
                let key = p
                    .get("key")
                    .or_else(|| p.get("token"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                let Some(k) = key else {
                    return Vec::new();
                };
                if is_valid_opaque_id(k) {
                    vec![InlineNode::Emoji { emoji: crate::emoji::lark_key_to_emoji_ref(k) }]
                } else {
                    vec![InlineNode::text(format!(":{k}:"))]
                }
            }
            "person" | "person_v1" => {
                let uid = p
                    .get("userID")
                    .or_else(|| p.get("user_id"))
                    .or_else(|| p.get("id"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .unwrap_or("");
                let resolved = self
                    .mentions
                    .iter()
                    .find(|m| m.user == uid)
                    .and_then(|m| m.name.as_deref())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
                    .unwrap_or_else(|| extract_raw_text(p, self.mentions, 0));
                if resolved.is_empty() { Vec::new() } else { vec![InlineNode::text(resolved)] }
            }
            "person_list" => {
                let names: Vec<String> = p
                    .get("persons")
                    .or_else(|| p.get("person_list"))
                    .or_else(|| p.get("personList"))
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .filter_map(|item| {
                        if let Some(raw_id) = item.as_str().map(str::trim).filter(|s| !s.is_empty()) {
                            return Some(
                                self.mentions
                                    .iter()
                                    .find(|m| m.user == raw_id)
                                    .and_then(|m| m.name.as_deref())
                                    .map(str::trim)
                                    .filter(|s| !s.is_empty())
                                    .unwrap_or(raw_id)
                                    .to_string(),
                            );
                        }
                        let ip = props_of(item);
                        let id = ip
                            .get("id")
                            .or_else(|| ip.get("userID"))
                            .or_else(|| ip.get("user_id"))
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .unwrap_or("");
                        let name = self
                            .mentions
                            .iter()
                            .find(|m| !id.is_empty() && m.user == id)
                            .and_then(|m| m.name.as_deref())
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(str::to_string)
                            .or_else(|| ip.get("name").and_then(Value::as_str).map(|s| s.trim().to_string()))
                            .unwrap_or_else(|| extract_raw_text(ip, self.mentions, 0));
                        (!name.is_empty()).then_some(name)
                    })
                    .collect();
                if names.is_empty() { Vec::new() } else { vec![InlineNode::text(names.join(", "))] }
            }
            "local_datetime" => {
                let raw = extract_raw_text(p, self.mentions, 0);
                if !raw.is_empty() {
                    vec![InlineNode::text(raw)]
                } else if let Some(formatted) = p
                    .get("millisecond")
                    .or_else(|| p.get("ms"))
                    .or_else(|| p.get("timestamp"))
                    .and_then(|v| v.as_i64().or_else(|| v.as_str().and_then(|s| s.trim().parse::<i64>().ok())))
                    .and_then(format_epoch_ms_utc)
                {
                    vec![InlineNode::text(formatted)]
                } else {
                    Vec::new()
                }
            }
            "a" | "link" => {
                let label = if !sub_elems.is_empty() {
                    self.collect_inline_nodes(sub_elems, depth + 1)
                } else {
                    let s = extract_raw_text(p, self.mentions, 0);
                    if s.is_empty() { Vec::new() } else { vec![InlineNode::text(s)] }
                };
                let url = p
                    .get("href")
                    .or_else(|| p.get("url"))
                    .and_then(Value::as_str)
                    .filter(|u| is_browsable_card_url(u))
                    .or_else(|| {
                        p.get("multi_url")
                            .and_then(|mu| mu.get("pc_url").or_else(|| mu.get("url")))
                            .and_then(Value::as_str)
                            .filter(|u| is_browsable_card_url(u))
                    });
                match url {
                    Some(u) => vec![InlineNode::link(u.trim(), label)],
                    None => label,
                }
            }
            "code_span" => {
                let code = extract_raw_text(p, self.mentions, 0);
                if code.is_empty() {
                    Vec::new()
                } else {
                    vec![InlineNode::styled(TextStyleFlags::NONE.code(), vec![InlineNode::text(code)])]
                }
            }
            "text_tag" | "number_tag" => {
                let text = extract_raw_text(elem, self.mentions, 0);
                if text.is_empty() {
                    Vec::new()
                } else {
                    vec![InlineNode::styled(TextStyleFlags::NONE.code(), vec![InlineNode::text(text)])]
                }
            }
            "markdown_emphasis" => {
                let inner = self.collect_inline_nodes(sub_elems, depth + 1);
                if inner.is_empty() {
                    Vec::new()
                } else {
                    let style = p.get("style").and_then(Value::as_str).unwrap_or("");
                    let mut flags = TextStyleFlags::NONE;
                    if style.contains("bold") {
                        flags = flags.bold();
                    }
                    if style.contains("italic") {
                        flags = flags.italic();
                    }
                    if flags.is_empty() { inner } else { vec![InlineNode::styled(flags, inner)] }
                }
            }
            "br" => vec![InlineNode::LineBreak],
            _ => {
                if !sub_elems.is_empty() {
                    self.collect_inline_nodes(sub_elems, depth + 1)
                } else {
                    let s = extract_raw_text(p, self.mentions, 0);
                    if s.is_empty() {
                        Vec::new()
                    } else if tag == "lark_md" || tag == "markdown" {
                        parse_inlines_with_mentions(
                            &normalize_card_markdown(&s, self.mentions),
                            self.mentions,
                            self.self_id,
                        )
                    } else {
                        vec![InlineNode::text(s)]
                    }
                }
            }
        }
    }

    fn collect_inline_nodes(&self, elems: &[Value], depth: usize) -> Vec<InlineNode> {
        let mut out = Vec::new();
        for e in elems {
            out.extend(self.inline_node_inlines(e, depth + 1));
        }
        out
    }

    fn collect_inline_text(&self, elems: &[Value], depth: usize) -> String {
        let _ = depth;
        elems.iter().map(|e| extract_raw_text(e, self.mentions, 0)).collect::<Vec<_>>().join("")
    }

    fn collect_note_inlines(&mut self, elems: &[Value], depth: usize) -> Vec<InlineNode> {
        let mut out = Vec::new();
        for e in elems {
            let tag = e.get("tag").and_then(Value::as_str).unwrap_or_default().to_ascii_lowercase();
            if tag == "img" || tag == "image" {
                for key in extract_image_lookup_keys(e) {
                    if let Some(att) = self.att_by_key.get(&key).copied()
                        && let Some(mapped) = map_gw_attachment(att)
                    {
                        self.used_assets.insert(mapped.asset_id.as_str().to_string());
                    }
                }
                continue;
            }
            let part = self.inline_node_inlines(e, depth + 1);
            if !part.is_empty() {
                if !out.is_empty() {
                    out.push(InlineNode::text(" "));
                }
                out.extend(part);
            }
        }
        out
    }

    fn append_remaining_attachments(&mut self) {
        for att in &self.content.attachments {
            if self.attachment_count >= MAX_CARD_ATTACHMENTS {
                break;
            }
            if let Some(mapped) = map_gw_attachment(att)
                && self.used_assets.insert(mapped.asset_id.as_str().to_string())
            {
                self.push_block(ContentBlock::Attachment { attachment: mapped });
            }
        }
        if let Some(media) = self.content.media.as_deref().map(str::trim).filter(|s| is_safe_media_segment(s))
            && self.attachment_count < MAX_CARD_ATTACHMENTS
            && self.used_assets.insert(media.to_string())
        {
            self.push_block(ContentBlock::Attachment {
                attachment: AttachmentRef {
                    asset_id: AssetId::from(media),
                    kind: MediaKind::Image,
                    downloadable: true,
                    name: self.content.name.clone(),
                    mime: self.content.mime.clone(),
                    size_bytes: self.content.size,
                    width: self.content.width,
                    height: self.content.height,
                    duration_ms: None,
                    is_voice_note: false,
                    transcript: None,
                    caption: None,
                },
            });
        }
    }

    fn append_remaining_actions(&mut self) {
        let raw_labels = extract_raw_card_action_labels(self.content.raw.as_ref());
        let mut used_urls: HashSet<String> = self
            .actions
            .iter()
            .filter_map(|a| match a {
                CardAction::Link { url, .. } => Some(url.clone()),
                _ => None,
            })
            .collect();
        let actions: &BTreeMap<String, GwCardActionLink> = &self.content.actions;
        for (key, link) in actions {
            if self.actions.len() >= MAX_CARD_ACTIONS {
                break;
            }
            if self.used_action_keys.contains(key) {
                continue;
            }
            if let Some(url) = link.url.as_deref().map(str::trim).filter(|u| is_browsable_card_url(u))
                && used_urls.insert(url.to_string())
            {
                let label = raw_labels
                    .get(key)
                    .or_else(|| raw_labels.get(url))
                    .cloned()
                    .unwrap_or_else(|| "Open link".to_string());
                self.push_action(CardAction::Link { label, url: url.to_string() });
            }
        }
    }
}

fn is_plain_text_node(v: &Value) -> bool {
    v.get("tag").and_then(Value::as_str).is_some_and(|t| t.eq_ignore_ascii_case("plain_text"))
}

fn is_quoted_link_title(rest: &str) -> bool {
    let mut chars = rest.chars();
    let Some(quote) = chars.next().filter(|&c| c == '"' || c == '\'') else {
        return false;
    };
    while let Some(ch) = chars.next() {
        if ch == '\\' {
            if chars.next().is_none() {
                return false;
            }
            continue;
        }
        if ch == quote {
            return chars.next().is_none();
        }
    }
    false
}

fn parse_inline_asset_image(slice: &str) -> Option<(usize, &str, &str)> {
    let bytes = slice.as_bytes();
    if !slice.starts_with("![") {
        return None;
    }
    let mut depth = 1usize;
    let mut pos = 2usize;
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
    let dest_start = close_bracket + 2;
    let close_paren = slice[dest_start..].find(')')? + dest_start;
    let inside = &slice[dest_start..close_paren];
    if inside.contains(['\n', '\r']) {
        return None;
    }
    let trimmed_dest = inside.trim();
    let (key, rest) = if let Some(after_lt) = trimmed_dest.strip_prefix('<') {
        let gt = after_lt.find('>')?;
        (&after_lt[..gt], after_lt[gt + 1..].trim())
    } else {
        match trimmed_dest.find(char::is_whitespace) {
            Some(ws_idx) => (&trimmed_dest[..ws_idx], trimmed_dest[ws_idx..].trim()),
            None => (trimmed_dest, ""),
        }
    };
    if !rest.is_empty() && !is_quoted_link_title(rest) {
        return None;
    }
    if key.is_empty() || key.chars().any(|c| c.is_whitespace() || matches!(c, '(' | ')' | '<' | '>')) {
        return None;
    }
    Some((close_paren + 1, slice[2..close_bracket].trim(), key))
}

fn resolve_person_token(token: &str, mentions: &[Mention]) -> String {
    let trimmed = token.trim();
    mentions
        .iter()
        .find(|m| m.user == trimmed)
        .and_then(|m| m.name.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(trimmed)
        .to_string()
}

fn format_table_cell(inner: &Value, data_type: &str, mentions: &[Mention]) -> String {
    if data_type == "date"
        && let Some(ms) = inner.as_i64().or_else(|| inner.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
        && let Some(formatted) = format_epoch_ms_utc(ms)
    {
        return formatted;
    }
    match inner {
        Value::String(s) => {
            if data_type == "persons" {
                resolve_person_token(s, mentions)
            } else {
                s.trim().to_string()
            }
        }
        Value::Number(n) => n.to_string(),
        Value::Bool(b) => b.to_string(),
        Value::Array(arr) => arr
            .iter()
            .filter_map(|item| {
                if let Some(s) = item.as_str() {
                    let val =
                        if data_type == "persons" { resolve_person_token(s, mentions) } else { s.trim().to_string() };
                    return (!val.is_empty()).then_some(val);
                }
                let text = extract_raw_text(item, mentions, 0);
                let val = if !text.is_empty() {
                    text
                } else if let Some(id) = item
                    .as_object()
                    .and_then(|o| o.get("id").or_else(|| o.get("user_id")).or_else(|| o.get("userID")))
                    .and_then(Value::as_str)
                {
                    resolve_person_token(id, mentions)
                } else {
                    item.as_object()
                        .and_then(|o| o.get("value"))
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .unwrap_or("")
                        .to_string()
                };
                (!val.is_empty()).then_some(val)
            })
            .collect::<Vec<_>>()
            .join(", "),
        Value::Object(obj) => {
            if data_type == "persons"
                && let Some(id) =
                    obj.get("id").or_else(|| obj.get("user_id")).or_else(|| obj.get("userID")).and_then(Value::as_str)
            {
                let name = obj.get("name").and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty());
                return name.map(str::to_string).unwrap_or_else(|| resolve_person_token(id, mentions));
            }
            extract_raw_text(inner, mentions, 0)
        }
        Value::Null => String::new(),
    }
}

fn is_notation_style(p: &Value) -> bool {
    p.get("text_size").and_then(Value::as_str) == Some("notation")
        || p.get("textStyle").and_then(|s| s.get("size")).and_then(Value::as_str) == Some("notation")
}

fn inlines_are_stub(inlines: &[InlineNode]) -> bool {
    let mut text = String::new();
    for node in inlines {
        match node {
            InlineNode::Text { text: t } => text.push_str(t),
            InlineNode::LineBreak => text.push('\n'),
            InlineNode::Styled { children, .. } | InlineNode::Link { label: children, .. } => {
                if !inlines_are_plain_text_into(children, &mut text) {
                    return false;
                }
            }
            _ => return false,
        }
    }
    is_forbidden_or_stub(&text)
}

fn inlines_are_plain_text_into(inlines: &[InlineNode], out: &mut String) -> bool {
    for node in inlines {
        match node {
            InlineNode::Text { text } => out.push_str(text),
            InlineNode::LineBreak => out.push('\n'),
            InlineNode::Styled { children, .. } => {
                if !inlines_are_plain_text_into(children, out) {
                    return false;
                }
            }
            _ => return false,
        }
    }
    true
}

fn inlines_have_interactive(inlines: &[InlineNode]) -> bool {
    inlines.iter().any(|n| match n {
        InlineNode::Link { .. } | InlineNode::Mention { .. } => true,
        InlineNode::Styled { children, .. } => inlines_have_interactive(children),
        _ => false,
    })
}

fn strip_md_bold(s: &str) -> String {
    let t = s.trim();
    t.strip_prefix("**").and_then(|inner| inner.strip_suffix("**")).map(str::trim).unwrap_or(t).to_string()
}

fn split_key_value_text(raw: &str) -> Option<(String, String)> {
    if let Some((l, v)) = split_key_value_pair(raw) {
        return Some((l, v));
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() { None } else { Some((String::new(), strip_md_bold(trimmed))) }
}

fn split_key_value_pair(raw: &str) -> Option<(String, String)> {
    let trimmed = raw.trim();
    if let Some((first, rest)) = trimmed.split_once('\n') {
        let label = strip_md_bold(first).trim_end_matches([':', '：']).trim().to_string();
        let value = strip_md_bold(rest.trim());
        if !label.is_empty() && !value.is_empty() && !label.contains('\n') {
            return Some((label, value));
        }
    }
    for sep in ['：', ':'] {
        if let Some((l, v)) = trimmed.split_once(sep) {
            let label = strip_md_bold(l);
            let value = strip_md_bold(v);
            if !label.is_empty() && !value.is_empty() && !label.contains("://") && !value.starts_with("//") {
                return Some((label, value));
            }
        }
    }
    None
}

fn col_as_plain_field(col: &CardBuilder<'_>) -> Option<(String, String)> {
    if !col.actions.is_empty() || !col.fields.is_empty() || col.body.is_empty() || col.body.len() > 2 {
        return None;
    }
    let mut lines = Vec::new();
    for b in &col.body {
        match b {
            ContentBlock::Paragraph { inlines } | ContentBlock::Heading { inlines, .. } => {
                if inlines_have_interactive(inlines) {
                    return None;
                }
                let mut buf = String::new();
                if !inlines_are_plain_text_into(inlines, &mut buf) {
                    return None;
                }
                for l in buf.lines().map(str::trim).filter(|s| !s.is_empty()) {
                    lines.push(l.to_string());
                }
            }
            _ => return None,
        }
    }
    if lines.len() == 2 {
        let label = strip_md_bold(&lines[0]).trim_end_matches([':', '：']).trim().to_string();
        let value = strip_md_bold(&lines[1]);
        if !label.is_empty()
            && !value.is_empty()
            && label.chars().count() <= MAX_FIELD_LABEL_CHARS
            && value.chars().count() <= MAX_FIELD_VALUE_CHARS
        {
            return Some((label, value));
        }
    } else if lines.len() == 1 {
        return split_key_value_pair(&lines[0]).filter(|(label, value)| {
            label.chars().count() <= MAX_FIELD_LABEL_CHARS && value.chars().count() <= MAX_FIELD_VALUE_CHARS
        });
    }
    None
}

fn extract_raw_card_action_labels(raw: Option<&Value>) -> HashMap<String, String> {
    fn walk(val: &Value, depth: usize, out: &mut HashMap<String, String>) {
        if depth > MAX_TEXT_DEPTH {
            return;
        }
        match val {
            Value::Array(items) => {
                for item in items {
                    walk(item, depth + 1, out);
                }
            }
            Value::Object(obj) => {
                if obj.get("tag").and_then(Value::as_str) == Some("button") {
                    let p = props_of(val);
                    let label = p.get("text").map(|v| extract_raw_text(v, &[], 0)).filter(|s| !s.is_empty());
                    if let Some(label) = label {
                        for k in ["action_id", "actionID", "actionId", "element_id", "name"] {
                            if let Some(id) = p.get(k).and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty())
                            {
                                out.entry(id.to_string()).or_insert_with(|| label.clone());
                            }
                        }
                        if let Some(u) = p.get("url").and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty()) {
                            out.entry(u.to_string()).or_insert_with(|| label.clone());
                        }
                    }
                }
                for child in obj.values() {
                    if matches!(child, Value::Array(_) | Value::Object(_)) {
                        walk(child, depth + 1, out);
                    }
                }
            }
            _ => {}
        }
    }
    let mut out = HashMap::new();
    if let Some(r) = raw {
        walk(r, 0, &mut out);
    }
    out
}

// ---------------------------------------------------------------------------
// Doc-aligned & adversarial unit tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn card_1_0_alert_maps_header_tags_fields_note_and_actions() {
        let doc = json!({
            "header": {
                "template": "red",
                "title": { "tag": "plain_text", "content": "Prod Alert" },
                "subtitle": { "tag": "plain_text", "content": "us-east-1" },
                "text_tag_list": [
                    { "tag": "text_tag", "text": { "tag": "plain_text", "content": "P1" } },
                    { "tag": "text_tag", "text": { "tag": "plain_text", "content": "Degraded" } }
                ]
            },
            "elements": [
                {
                    "tag": "div",
                    "fields": [
                        { "is_short": true, "text": { "tag": "lark_md", "content": "**Service**\napi-gw" } },
                        { "is_short": true, "text": { "tag": "lark_md", "content": "**Error Rate**\n12.4%" } },
                        { "is_short": false, "text": { "tag": "lark_md", "content": "Owner: <at id=u_1>Alice</at> · [Runbook](https://ops.example.invalid/rb)" } }
                    ]
                },
                { "tag": "hr" },
                { "tag": "markdown", "content": "<font color='red'>Latency > 2s</font> <text_tag>auto</text_tag>" },
                {
                    "tag": "action",
                    "actions": [
                        { "tag": "button", "action_id": "ack_btn", "type": "primary", "text": { "tag": "plain_text", "content": "Acknowledge" } },
                        { "tag": "button", "action_id": "mute_btn", "type": "danger", "disabled": true, "text": { "tag": "plain_text", "content": "Mute" } },
                        {
                            "tag": "button",
                            "text": { "tag": "plain_text", "content": "Dashboard" },
                            "multi_url": { "pc_url": "https://dash.example.invalid/1" }
                        }
                    ]
                },
                { "tag": "note", "elements": [{ "tag": "plain_text", "content": "Updated 22:40" }] }
            ]
        });

        let c = Content { kind: "card".into(), raw: Some(doc), schema: Some("1.0".into()), ..Default::default() };
        let mentions = vec![Mention { user: "u_1".into(), name: Some("Alice".into()) }];
        let mc = map_card_content(&c, &mentions, "u_1", None, Some("interactive".into()));
        assert_eq!(mc.validate(), Ok(()));
        assert_eq!(mc.provenance.fidelity, ContentFidelity::Full);

        let ContentBlock::Card { card } = &mc.blocks[0] else {
            panic!("expected Card block");
        };
        let header = card.header.as_ref().unwrap();
        assert_eq!(header.title, "Prod Alert");
        assert_eq!(header.subtitle.as_deref(), Some("us-east-1 · P1 · Degraded"));
        assert_eq!(header.tone, CardTone::Danger);

        assert_eq!(card.fields.len(), 2);
        assert_eq!(card.fields[0], CardField { label: "Service".into(), value: "api-gw".into(), short: true });
        assert_eq!(card.fields[1], CardField { label: "Error Rate".into(), value: "12.4%".into(), short: true });

        assert!(card.body.iter().any(|b| matches!(b, ContentBlock::Divider)));
        assert!(mc.mentions_self(), "Owner mention in rich field must preserve self mention");

        assert_eq!(card.actions.len(), 3);
        assert!(matches!(
            &card.actions[0],
            CardAction::Button { label, style: CardActionStyle::Primary, disabled: false, .. } if label == "Acknowledge"
        ));
        assert!(matches!(
            &card.actions[1],
            CardAction::Button { label, style: CardActionStyle::Danger, disabled: true, .. } if label == "Mute"
        ));
        assert!(matches!(
            &card.actions[2],
            CardAction::Link { label, url } if label == "Dashboard" && url == "https://dash.example.invalid/1"
        ));

        let footer_text = card.footer.as_ref().map(|f| format!("{f:?}")).unwrap_or_default();
        assert!(footer_text.contains("Updated 22:40"));
    }

    #[test]
    fn card_2_0_doc_fixture_maps_columns_table_panel_image_note_and_behaviors() {
        let doc = json!({
            "schema": "2.0",
            "header": {
                "template": "blue",
                "title": { "tag": "plain_text", "content": "项目运维日报通知" },
                "subtitle": { "tag": "plain_text", "content": "监控汇总" },
                "text_tag_list": [{ "tag": "text_tag", "text": { "tag": "plain_text", "content": "运行中" } }]
            },
            "body": {
                "elements": [
                    { "tag": "markdown", "content": "核心指标巡检结果：" },
                    { "tag": "hr" },
                    {
                        "tag": "column_set",
                        "columns": [
                            { "tag": "column", "elements": [{ "tag": "markdown", "content": "**CPU 利用率**\n24.5%" }] },
                            { "tag": "column", "elements": [{ "tag": "markdown", "content": "**内存占用**\n62.1%" }] }
                        ]
                    },
                    {
                        "tag": "table",
                        "columns": [
                            { "name": "service", "display_name": "服务名" },
                            { "name": "status", "display_name": "状态" }
                        ],
                        "rows": [
                            { "service": "Auth", "status": "正常" },
                            { "service": "Pay", "status": "正常" }
                        ]
                    },
                    {
                        "tag": "collapsible_panel",
                        "header": { "title": { "tag": "plain_text", "content": "错误日志" } },
                        "elements": [{ "tag": "markdown", "content": "`timeout ok`" }]
                    },
                    {
                        "tag": "img",
                        "img_key": "img_v2_trend",
                        "alt": { "tag": "plain_text", "content": "趋势图" }
                    },
                    {
                        "tag": "column_set",
                        "columns": [
                            { "tag": "column", "elements": [{ "tag": "button", "type": "primary", "text": { "tag": "plain_text", "content": "确认" } }] },
                            {
                                "tag": "column",
                                "elements": [{
                                    "tag": "button",
                                    "text": { "tag": "plain_text", "content": "详情" },
                                    "behaviors": [{ "type": "open_url", "default_url": "https://open.feishu.cn/docs" }]
                                }]
                            }
                        ]
                    },
                    { "tag": "note", "elements": [{ "tag": "plain_text", "content": "自动同步" }] }
                ]
            }
        });

        let c = Content {
            kind: "card".into(),
            raw: Some(doc),
            attachments: vec![GwAttachment {
                kind: "image".into(),
                media: "media_trend_1".into(),
                key: Some("img_v2_trend".into()),
                width: Some(800),
                height: Some(400),
                ..Default::default()
            }],
            ..Default::default()
        };

        let mc = map_card_content(&c, &[], "u_self", None, None);
        assert_eq!(mc.validate(), Ok(()));
        let ContentBlock::Card { card } = &mc.blocks[0] else { panic!() };
        assert_eq!(card.header.as_ref().unwrap().tone, CardTone::Info);
        assert_eq!(card.fields.len(), 2);
        assert!(card.fields.iter().all(|f| f.short));
        assert_eq!(card.fields[0].label, "CPU 利用率");
        assert_eq!(card.fields[0].value, "24.5%");

        // Inline image bound once with caption and not duplicated at bottom.
        let img_count = card
            .body
            .iter()
            .filter(|b| matches!(b, ContentBlock::Attachment { attachment } if attachment.caption.as_deref() == Some("趋势图")))
            .count();
        assert_eq!(img_count, 1);
        assert!(card.body.iter().any(|b| matches!(b, ContentBlock::List { items, .. } if items.len() == 2)));
        assert!(card.body.iter().any(|b| matches!(b, ContentBlock::BlockQuote { .. })));
        assert!(card.footer.is_some());
        assert!(
            matches!(&card.actions[0], CardAction::Button { label, style: CardActionStyle::Primary, .. } if label == "确认")
        );
        assert!(
            matches!(&card.actions[1], CardAction::Link { label, url } if label == "详情" && url == "https://open.feishu.cn/docs")
        );
    }

    #[test]
    fn internal_protobuf_raw_card_maps_properties_and_filters_internal_callbacks() {
        let raw = json!({
            "schema": "2.0",
            "header": {
                "tag": "header",
                "property": {
                    "template": "purple",
                    "title": { "tag": "plain_text", "property": { "i18nContent": { "zh_cn": "CI 流水线", "en_us": "CI" } } },
                    "subTitle": { "tag": "plain_text", "property": { "content": "main" } },
                    "textTagList": [{ "tag": "text_tag", "property": { "text": { "property": { "content": "通过" } } } }]
                }
            },
            "newBody": {
                "tag": "body",
                "property": {
                    "elements": [
                        {
                            "tag": "markdown",
                            "property": {
                                "elements": [
                                    { "tag": "plain_text", "property": { "content": "触发人：" } },
                                    { "tag": "at", "property": { "userID": "u_self" } }
                                ]
                            }
                        },
                        {
                            "tag": "action",
                            "property": {
                                "actions": [
                                    { "tag": "button", "property": { "actionID": "act_log", "text": { "property": { "content": "查看日志" } } } },
                                    { "tag": "button", "property": { "actionID": "act_cb", "type": "danger", "text": { "property": { "content": "回滚" } } } }
                                ]
                            }
                        }
                    ]
                }
            }
        });

        let c = Content {
            kind: "card".into(),
            raw: Some(raw),
            actions: BTreeMap::from([
                (
                    "act_log".into(),
                    GwCardActionLink { method: "open_url".into(), url: Some("https://ci.example.invalid/1".into()) },
                ),
                (
                    "act_cb".into(),
                    GwCardActionLink {
                        method: "post".into(),
                        url: Some("https://open.feishu.cn/card/api/v2/callback".into()),
                    },
                ),
            ]),
            ..Default::default()
        };

        let mentions = vec![Mention { user: "u_self".into(), name: Some("Owner".into()) }];
        let mc = map_card_content(&c, &mentions, "u_self", None, None);
        assert_eq!(mc.validate(), Ok(()));
        assert!(mc.mentions_self());
        let ContentBlock::Card { card } = &mc.blocks[0] else { panic!() };
        let header = card.header.as_ref().unwrap();
        assert_eq!(header.title, "CI 流水线");
        assert_eq!(header.subtitle.as_deref(), Some("main · 通过"));
        assert_eq!(header.tone, CardTone::Info);
        assert_eq!(card.actions.len(), 2);
        assert!(matches!(&card.actions[0], CardAction::Link { label, .. } if label == "查看日志"));
        assert!(
            matches!(&card.actions[1], CardAction::Button { label, style: CardActionStyle::Danger, .. } if label == "回滚")
        );
    }

    #[test]
    fn upgrade_stub_is_suppressed_without_erasing_real_business_notices() {
        let old_gw = Content {
            kind: "card".into(),
            title: Some("SpaceX 告警事件降级提醒".into()),
            markdown: Some("请升级至最新版本客户端，以查看内容".into()),
            raw: None,
            ..Default::default()
        };
        let mc = map_card_content(&old_gw, &[], "u_self", Some("https://applink.feishu.cn/x".into()), None);
        assert_eq!(mc.validate(), Ok(()));
        assert_eq!(mc.provenance.fidelity, ContentFidelity::SummaryOnly);
        assert!(!mc.plain_fallback.contains("请升级"));
        let ContentBlock::Card { card } = &mc.blocks[0] else { panic!() };
        assert_eq!(card.header.as_ref().unwrap().title, "SpaceX 告警事件降级提醒");
        assert!(card.body.is_empty());

        // Stub-only raw JSON card keeps header and marks SummaryOnly.
        let stub_raw = Content {
            kind: "card".into(),
            raw: Some(json!({
                "header": { "title": { "content": "告警卡片" } },
                "elements": [{ "tag": "plain_text", "content": "请升级至最新版本客户端，以查看内容" }]
            })),
            ..Default::default()
        };
        let mc_stub_raw = map_card_content(&stub_raw, &[], "u_self", None, None);
        assert_eq!(mc_stub_raw.provenance.fidelity, ContentFidelity::SummaryOnly);
        assert!(!mc_stub_raw.plain_fallback.contains("请升级"));

        // Real business release notice mentioning upgrading client stays intact with Full fidelity.
        let real_notice = Content {
            kind: "card".into(),
            raw: Some(json!({
                "schema": "2.0",
                "header": { "title": { "content": "版本公告" } },
                "body": { "elements": [{ "tag": "markdown", "content": "请升级至最新版本客户端查看新版仪表盘" }] }
            })),
            ..Default::default()
        };
        let mc_real = map_card_content(&real_notice, &[], "u_self", None, None);
        assert_eq!(mc_real.provenance.fidelity, ContentFidelity::Full);
        assert!(mc_real.plain_fallback.contains("请升级至最新版本客户端查看新版仪表盘"));
    }

    #[test]
    fn unknown_elements_flattened_2d_and_adversarial_depth_validate_cleanly() {
        let unknown_and_flattened = Content {
            kind: "card".into(),
            raw: Some(json!({
                "title": "Compat Card",
                "elements": [
                    [{ "tag": "text", "text": "Hello " }, { "tag": "a", "text": "Docs", "href": "https://example.invalid/doc" }],
                    [{ "tag": "future_widget_xyz", "title": "Widget Copy" }],
                    [{ "tag": "future_container", "elements": [{ "tag": "plain_text", "content": "Nested Future Copy" }] }]
                ]
            })),
            ..Default::default()
        };
        let mc = map_card_content(&unknown_and_flattened, &[], "u_self", None, None);
        assert_eq!(mc.validate(), Ok(()));
        assert!(mc.plain_fallback.contains("Widget Copy"));
        assert!(mc.plain_fallback.contains("Nested Future Copy"));
        assert!(!mc.plain_fallback.contains("请升级"));

        // Adversarial depth (20) & block count (400).
        let mut deep = json!({ "tag": "plain_text", "content": "Deep leaf" });
        for _ in 0..20 {
            deep = json!({ "tag": "collapsible_panel", "elements": [deep] });
        }
        let many: Vec<Value> = (0..400).map(|i| json!({ "tag": "markdown", "content": format!("Line {i}") })).collect();
        let adv = Content {
            kind: "card".into(),
            raw: Some(json!({
                "schema": "2.0",
                "header": { "title": { "content": "Heavy Card" } },
                "body": { "elements": [deep, { "tag": "body", "elements": many }] }
            })),
            ..Default::default()
        };
        let mc_adv = map_card_content(&adv, &[], "u_self", None, None);
        assert_eq!(mc_adv.validate(), Ok(()));
    }

    #[test]
    fn blockquote_preserves_nested_fields_and_actions_p1() {
        let doc = Content {
            kind: "card".into(),
            raw: Some(json!({
                "schema": "2.0",
                "body": {
                    "elements": [{
                        "tag": "blockquote",
                        "elements": [
                            {
                                "tag": "div",
                                "text": { "tag": "plain_text", "content": "Quoted body" },
                                "fields": [
                                    { "is_short": true, "text": { "tag": "lark_md", "content": "**Owner**\nAlice" } }
                                ]
                            },
                            {
                                "tag": "button",
                                "text": { "tag": "plain_text", "content": "Approve" },
                                "url": "https://example.invalid/approve"
                            }
                        ]
                    }]
                }
            })),
            ..Default::default()
        };
        let mc = map_card_content(&doc, &[], "u_self", None, None);
        assert_eq!(mc.validate(), Ok(()));
        let ContentBlock::Card { card } = &mc.blocks[0] else { panic!() };
        assert_eq!(card.fields.len(), 1);
        assert_eq!(card.fields[0].label, "Owner");
        assert_eq!(card.fields[0].value, "Alice");
        assert_eq!(card.actions.len(), 1);
        assert!(
            matches!(&card.actions[0], CardAction::Link { label, url } if label == "Approve" && url == "https://example.invalid/approve")
        );
    }

    #[test]
    fn column_set_deduplicates_shared_assets_across_columns_p2() {
        let doc = Content {
            kind: "card".into(),
            attachments: vec![GwAttachment {
                kind: "image".into(),
                media: "media_shared_1".into(),
                key: Some("img_shared_1".into()),
                aliases: Vec::new(),
                name: Some("diagram.png".into()),
                mime: Some("image/png".into()),
                size: Some(1234),
                width: None,
                height: None,
            }],
            raw: Some(json!({
                "schema": "2.0",
                "body": {
                    "elements": [{
                        "tag": "column_set",
                        "columns": [
                            { "tag": "column", "elements": [{ "tag": "img", "img_key": "img_shared_1" }] },
                            { "tag": "column", "elements": [{ "tag": "img", "img_key": "img_shared_1" }] }
                        ]
                    }]
                }
            })),
            ..Default::default()
        };
        let mc = map_card_content(&doc, &[], "u_self", None, None);
        assert_eq!(mc.validate(), Ok(()));
        let ContentBlock::Card { card } = &mc.blocks[0] else { panic!() };
        let att_count = card.body.iter().filter(|b| matches!(b, ContentBlock::Attachment { .. })).count();
        assert_eq!(att_count, 1, "shared image across columns must emit only one Attachment block");
    }

    #[test]
    fn find_attr_value_respects_case_whitespace_and_token_boundaries_p3() {
        assert_eq!(find_attr_value(r#"ios_url="https://bad""#, &["url", "href"]), None);
        assert_eq!(find_attr_value(r#"data-id="wrong""#, &["id"]), None);
        assert_eq!(
            find_attr_value(r#"HREF="https://a.invalid" url='https://b.invalid'"#, &["url", "href"]).as_deref(),
            Some("https://b.invalid")
        );
        assert_eq!(find_attr_value(r#"URL = 'https://c.invalid'"#, &["url"]).as_deref(), Some("https://c.invalid"));
        assert_eq!(find_attr_value(r#"disabled ID=ou_123"#, &["id"]).as_deref(), Some("ou_123"));
    }

    #[test]
    fn upgrade_stub_detector_matches_tightened_contract_p4() {
        for stub in [
            "请升级至最新版本客户端查看此消息",
            "请升级至最新版本客户端，以查看内容",
            "请升级至最新版本客户端，以查看内容\n---",
            "The current version does not support viewing this content",
        ] {
            assert!(is_upgrade_stub(stub), "should detect stub: {stub}");
        }
        for real in [
            "App 已升级到最新版本，点击查看内容变更",
            "SDK 已更新至最新版本，请查看内容说明",
            "请更新至最新版本以查看此工单",
            "Please update your app to review the content policy",
            "Please upgrade the client to the latest version and check the contents of release notes",
            "Alert: please update client to latest version to inspect the content pipeline",
            "---",
        ] {
            assert!(!is_upgrade_stub(real), "must not misclassify real content: {real}");
        }
    }

    #[test]
    fn card_v2_alarm_pattern_parses_nested_links_jammed_headings_and_inline_alias_images() {
        let doc = Content {
            kind: "card".into(),
            attachments: vec![GwAttachment {
                kind: "image".into(),
                media: "m.chat.msg.img_v3_demo_orig".into(),
                key: Some("img_v3_demo_orig".into()),
                aliases: vec!["img_v3_demo_middle".into(), "img_v3_demo_thumb".into()],
                name: Some("metric.png".into()),
                ..Default::default()
            }],
            raw: Some(json!({
                "schema": "2.0",
                "header": {
                    "template": "red",
                    "main_title": { "tag": "plain_text", "content": "Latency Alert" }
                },
                "body": {
                    "elements": [{
                        "tag": "markdown",
                        "content": concat!(
                            "**Policy**: [[P1][RS] API Edge](https://ops.example.invalid/alerts/1) ",
                            "and [1 [MiniApp]](https://apps.example.invalid/m/2) 恢复处理。### 指标图\n",
                            "![Metric Image](img_v3_demo_thumb)"
                        )
                    }]
                }
            })),
            ..Default::default()
        };
        let mc = map_card_content(&doc, &[], "u_self", None, None);
        assert_eq!(mc.validate(), Ok(()));
        let ContentBlock::Card { card } = &mc.blocks[0] else { panic!() };
        assert_eq!(card.header.as_ref().map(|h| h.title.as_str()), Some("Latency Alert"));
        assert_eq!(card.header.as_ref().map(|h| h.tone), Some(CardTone::Danger));

        assert!(card.body.iter().any(|b| matches!(b, ContentBlock::Heading { level: 3, .. })));
        let atts: Vec<&AttachmentRef> = card
            .body
            .iter()
            .filter_map(|b| match b {
                ContentBlock::Attachment { attachment } => Some(attachment),
                _ => None,
            })
            .collect();
        assert_eq!(atts.len(), 1);
        assert_eq!(atts[0].asset_id.as_str(), "m.chat.msg.img_v3_demo_orig");
        assert_eq!(atts[0].caption.as_deref(), Some("Metric Image"));
        assert!(!mc.plain_fallback.contains("[Metric Image]"));
    }

    #[test]
    fn card_v2_templates_body_card_header_icon_dedup_card_link_and_config_summary() {
        let template_cases = [
            ("blue", CardTone::Info),
            ("wathet", CardTone::Info),
            ("indigo", CardTone::Info),
            ("purple", CardTone::Info),
            ("violet", CardTone::Info),
            ("turquoise", CardTone::Success),
            ("green", CardTone::Success),
            ("lime", CardTone::Success),
            ("yellow", CardTone::Warn),
            ("orange", CardTone::Warn),
            ("red", CardTone::Danger),
            ("carmine", CardTone::Danger),
            ("grey", CardTone::Neutral),
            ("default", CardTone::Neutral),
        ];
        for (tmpl, expected) in template_cases {
            let doc = Content {
                kind: "card".into(),
                raw: Some(json!({
                    "schema": "2.0",
                    "header": { "template": tmpl, "title": { "tag": "plain_text", "content": tmpl } },
                    "body": { "elements": [{ "tag": "markdown", "content": "ok" }] }
                })),
                ..Default::default()
            };
            let mc = map_card_content(&doc, &[], "u_self", None, None);
            let ContentBlock::Card { card } = &mc.blocks[0] else { panic!() };
            assert_eq!(card.header.as_ref().map(|h| h.tone), Some(expected), "template {tmpl}");
        }

        // Protobuf-style card_header inside body + header.icon dedup + card_link dedup.
        let mut actions = BTreeMap::new();
        actions.insert(
            "act_dup".into(),
            GwCardActionLink { method: "open_url".into(), url: Some("https://ops.example.invalid/card".into()) },
        );
        let proto_card = Content {
            kind: "card".into(),
            actions,
            attachments: vec![GwAttachment {
                kind: "image".into(),
                media: "media_hdr_icon".into(),
                key: Some("img_hdr_icon".into()),
                ..Default::default()
            }],
            raw: Some(json!({
                "card_link": { "pc_url": "https://ops.example.invalid/card" },
                "body": {
                    "elements": [
                        {
                            "tag": "card_header",
                            "i18n_title": { "zh_cn": "中文标题", "en_us": "EN" },
                            "i18n_subtitle": { "zh_cn": "副标题" },
                            "icon": { "img_key": "img_hdr_icon" },
                            "template": "wathet"
                        },
                        { "tag": "markdown", "content": "Body text" }
                    ]
                }
            })),
            ..Default::default()
        };
        let mc = map_card_content(&proto_card, &[], "u_self", None, None);
        assert_eq!(mc.validate(), Ok(()));
        let ContentBlock::Card { card } = &mc.blocks[0] else { panic!() };
        assert_eq!(card.header.as_ref().map(|h| h.title.as_str()), Some("中文标题"));
        assert_eq!(card.header.as_ref().and_then(|h| h.subtitle.as_deref()), Some("副标题"));
        assert_eq!(card.header.as_ref().map(|h| h.tone), Some(CardTone::Info));
        assert!(
            card.body.iter().all(|b| !matches!(b, ContentBlock::Attachment { .. })),
            "header icon must not become body attachment"
        );
        assert_eq!(card.actions.len(), 1, "duplicate card_link / action URL must be deduped");

        // Stub-only card falls back to `config.summary` as Unsupported summary.
        let stub_with_summary = Content {
            kind: "card".into(),
            raw: Some(json!({
                "schema": "2.0",
                "config": { "summary": { "content": "Deployment notice" } },
                "body": { "elements": [{ "tag": "markdown", "content": "请升级至最新版本客户端，以查看内容" }] }
            })),
            ..Default::default()
        };
        let mc_stub = map_card_content(&stub_with_summary, &[], "u_self", None, None);
        assert!(matches!(
            &mc_stub.blocks[0],
            ContentBlock::Unsupported { unsupported } if unsupported.summary.as_deref() == Some("Deployment notice")
        ));
    }

    #[test]
    fn card_v2_pseudo_html_tags_code_fences_and_escaped_table_pipes() {
        let mentions = vec![
            Mention { user: "u_alice".into(), name: Some("Alice".into()) },
            Mention { user: "u_bob".into(), name: Some("Bob".into()) },
        ];
        let md = concat!(
            "<a href=https://docs.example.invalid/a/b><b>Docs</b></a> · ",
            "<at ids=\"u_alice, u_bob\"></at> · ",
            "<number_tag url=\"https://metrics.example.invalid/1\">42</number_tag> · ",
            "<local_datetime millisecond=\"1700000000000\"></local_datetime><hr/>",
            "Code: `<a href=\"raw\">keep</a>`\n",
            "```html\n<a href=\"fence\">kept</a>\n```\n",
            "| Key | Expr |\n",
            "| --- | --- |\n",
            "| Or | a \\| b |"
        );
        let doc = Content {
            kind: "card".into(),
            raw: Some(json!({ "schema": "2.0", "body": { "elements": [{ "tag": "markdown", "content": md }] } })),
            ..Default::default()
        };
        let mc = map_card_content(&doc, &mentions, "u_self", None, None);
        assert_eq!(mc.validate(), Ok(()));
        let ContentBlock::Card { card } = &mc.blocks[0] else { panic!() };
        assert!(card.body.iter().any(|b| matches!(b, ContentBlock::Divider)));
        assert!(
            card.body
                .iter()
                .any(|b| matches!(b, ContentBlock::CodeBlock { code, .. } if code.contains("<a href=\"fence\">")))
        );
        assert!(mc.plain_fallback.contains("https://docs.example.invalid/a/b"));
        assert!(mc.plain_fallback.contains("2023-11-14 22:13 UTC"));
        assert!(mc.plain_fallback.contains("a | b"));
        assert!(mc.plain_fallback.contains("<a href=\"raw\">keep</a>"));
        assert!(!mc.plain_fallback.contains("<number_tag"));
    }

    #[test]
    fn card_v2_components_plain_text_img_combination_note_icon_table_chart_container() {
        let mentions = vec![Mention { user: "ou_1".into(), name: Some("Carol".into()) }];
        let doc = Content {
            kind: "card".into(),
            attachments: vec![
                GwAttachment {
                    kind: "image".into(),
                    media: "m_comb_1".into(),
                    key: Some("k_comb_1".into()),
                    ..Default::default()
                },
                GwAttachment {
                    kind: "image".into(),
                    media: "m_note_ico".into(),
                    key: Some("k_note_ico".into()),
                    ..Default::default()
                },
            ],
            raw: Some(json!({
                "schema": "2.0",
                "body": {
                    "elements": [
                        { "tag": "div", "text": { "tag": "plain_text", "content": "**literal** [keep](raw) <at>" } },
                        { "tag": "img_combination", "img_list": ["k_comb_1"] },
                        { "tag": "person_list", "persons": ["ou_1"] },
                        { "tag": "local_datetime", "millisecond": "0" },
                        {
                            "tag": "table",
                            "columns": [
                                { "name": "who", "display_name": "Owner", "data_type": "persons" },
                                { "name": "when", "display_name": "At", "data_type": "date" }
                            ],
                            "rows": [{ "who": ["ou_1"], "when": 0 }]
                        },
                        {
                            "tag": "markdown_table",
                            "headers": ["ColA", "ColB"],
                            "rows": [["v1", "v2"]]
                        },
                        { "tag": "chart", "chart_spec": "{\"title\":\"Latency P99\"}" },
                        {
                            "tag": "interactive_container",
                            "tooltip": { "content": "Inspect trace" },
                            "behaviors": [{ "type": "open_url", "default_url": "https://trace.example.invalid/1" }],
                            "elements": []
                        },
                        {
                            "tag": "note",
                            "elements": [
                                { "tag": "img", "img_key": "k_note_ico" },
                                { "tag": "plain_text", "content": "Footnote" }
                            ]
                        }
                    ]
                }
            })),
            ..Default::default()
        };
        let mc = map_card_content(&doc, &mentions, "u_self", None, None);
        assert_eq!(mc.validate(), Ok(()));
        let ContentBlock::Card { card } = &mc.blocks[0] else { panic!() };
        assert!(
            matches!(&card.body[0], ContentBlock::Paragraph { inlines } if matches!(&inlines[0], InlineNode::Text { text } if text.contains("**literal**")))
        );
        let att_ids: Vec<&str> = card
            .body
            .iter()
            .filter_map(|b| match b {
                ContentBlock::Attachment { attachment } => Some(attachment.asset_id.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(att_ids, vec!["m_comb_1"], "note icon must be excluded from attachments");
        assert!(mc.plain_fallback.contains("1970-01-01 00:00 UTC"));
        assert!(mc.plain_fallback.contains("ColA：v1"));
        assert!(mc.plain_fallback.contains("Chart: Latency P99"));
        assert!(card.actions.iter().any(|a| matches!(a, CardAction::Link { label, .. } if label == "Inspect trace")));

        // Protobuf-style `property.imageID` (string and integer scalars) binds via `aliases`.
        let slot_card = Content {
            kind: "card".into(),
            attachments: vec![
                GwAttachment {
                    kind: "image".into(),
                    media: "m_slot_str".into(),
                    key: Some("img_slot_str".into()),
                    aliases: vec!["12".into()],
                    ..Default::default()
                },
                GwAttachment {
                    kind: "image".into(),
                    media: "m_slot_num".into(),
                    key: Some("img_slot_num".into()),
                    aliases: vec!["13".into()],
                    ..Default::default()
                },
            ],
            raw: Some(json!({
                "schema": "2.0",
                "newBody": {
                    "tag": "body",
                    "property": {
                        "elements": [
                            { "tag": "img", "property": { "imageID": "12" } },
                            { "tag": "img", "property": { "imageID": 13 } }
                        ]
                    }
                }
            })),
            ..Default::default()
        };
        let mc_slot = map_card_content(&slot_card, &[], "u_self", None, None);
        assert_eq!(mc_slot.validate(), Ok(()));
        let ContentBlock::Card { card: scard } = &mc_slot.blocks[0] else { panic!() };
        let slot_ids: Vec<&str> = scard
            .body
            .iter()
            .filter_map(|b| match b {
                ContentBlock::Attachment { attachment } => Some(attachment.asset_id.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(slot_ids, vec!["m_slot_str", "m_slot_num"]);
    }

    #[test]
    fn card_v2_column_set_skips_hoisting_long_prose_or_post_list_fields() {
        let doc = Content {
            kind: "card".into(),
            raw: Some(json!({
                "schema": "2.0",
                "body": {
                    "elements": [
                        {
                            "tag": "column_set",
                            "columns": [
                                { "tag": "column", "elements": [{ "tag": "markdown", "content": "**Summary**\nVery long prose paragraph explaining incident progression across multiple clusters exceeding normal compact metadata value thresholds cleanly so it must stay in body rather than hoisting into metadata fields at the top of the card UI view right here." }] },
                                { "tag": "column", "elements": [{ "tag": "markdown", "content": "**Impact**\nAnother concise col" }] }
                            ]
                        },
                        { "tag": "hr" },
                        {
                            "tag": "table",
                            "columns": [{ "name": "k", "display_name": "K" }],
                            "rows": [{ "k": "v" }]
                        },
                        {
                            "tag": "column_set",
                            "columns": [
                                { "tag": "column", "elements": [{ "tag": "markdown", "content": "**After**\nLater" }] },
                                { "tag": "column", "elements": [{ "tag": "markdown", "content": "**State**\nDone" }] }
                            ]
                        }
                    ]
                }
            })),
            ..Default::default()
        };
        let mc = map_card_content(&doc, &[], "u_self", None, None);
        assert_eq!(mc.validate(), Ok(()));
        let ContentBlock::Card { card } = &mc.blocks[0] else { panic!() };
        assert!(card.fields.is_empty(), "prose column_set and post-list column_set must stay in body");
        assert!(card.body.iter().any(|b| matches!(b, ContentBlock::List { .. })));
    }

    #[test]
    fn card_v2_degrades_cleanly_without_gateway_aliases_field() {
        // Mirrors gateway 612843b `PostAttachment` (no `aliases` field on the wire).
        let raw_content = serde_json::json!({
            "type": "card",
            "attachments": [
                {
                    "type": "image",
                    "ref": "med_primary_no_aliases",
                    "key": "img_v3_primary_only"
                },
                {
                    "type": "image",
                    "ref": "med_slot_no_aliases",
                    "key": "img_v3_secondary_only"
                }
            ],
            "raw": {
                "schema": "2.0",
                "body": {
                    "elements": [
                        { "tag": "img", "img_key": "img_v3_primary_only", "alt": { "content": "Primary" } },
                        { "tag": "img", "property": { "imageID": 42 }, "alt": { "content": "UnaliasedSlot" } }
                    ]
                }
            }
        });
        let parsed: Content = serde_json::from_value(raw_content).expect("deserialize legacy gateway content");
        assert_eq!(parsed.kind, "card");
        assert!(parsed.attachments.iter().all(|a| a.aliases.is_empty()));

        let mc = map_card_content(&parsed, &[], "u_self", None, None);
        assert_eq!(mc.validate(), Ok(()));
        let ContentBlock::Card { card } = &mc.blocks[0] else { panic!("expected Card") };

        let asset_ids: Vec<&str> = card
            .body
            .iter()
            .filter_map(|b| match b {
                ContentBlock::Attachment { attachment } => Some(attachment.asset_id.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(asset_ids, vec!["med_primary_no_aliases", "med_slot_no_aliases"]);
    }

    #[test]
    fn card_v2_e1_empty_new_body_falls_back_to_body_and_i18n_header() {
        let doc = Content {
            kind: "card".to_string(),
            raw: Some(serde_json::json!({
                "newBody": {},
                "body": {
                    "i18nElements": {
                        "en_us": [
                            {
                                "tag": "card_header",
                                "property": { "title": { "content": "Fallback Header" }, "template": "blue" }
                            },
                            {
                                "tag": "markdown",
                                "content": "Visible body copy"
                            }
                        ]
                    }
                }
            })),
            ..Default::default()
        };
        let mc = map_card_content(&doc, &[], "u_self", None, None);
        assert_eq!(mc.validate(), Ok(()));
        let ContentBlock::Card { card } = &mc.blocks[0] else { panic!("expected Card") };
        assert_eq!(card.header.as_ref().map(|h| h.title.as_str()), Some("Fallback Header"));
        assert!(mc.plain_fallback.contains("Visible body copy"));
    }

    #[test]
    fn card_v2_e4_e5_code_spans_tilde_fences_and_nested_image_alt() {
        assert_eq!(normalize_card_markdown("``a `<b>kept</b>` c``", &[]), "``a `<b>kept</b>` c``");
        assert_eq!(
            normalize_card_markdown("~~~html\n<a href=\"raw\">tilde_kept</a>\n~~~\n<b>bold</b>", &[]),
            "~~~html\n<a href=\"raw\">tilde_kept</a>\n~~~\n**bold**"
        );

        let doc = Content {
            kind: "card".to_string(),
            attachments: vec![
                GwAttachment {
                    kind: "image".to_string(),
                    media: "med_e4_nested".to_string(),
                    key: Some("img_e4_nested".to_string()),
                    ..Default::default()
                },
                GwAttachment {
                    kind: "image".to_string(),
                    media: "med_e4_angle".to_string(),
                    key: Some("img_e4_angle".to_string()),
                    ..Default::default()
                },
                GwAttachment {
                    kind: "image".to_string(),
                    media: "med_e4_titled".to_string(),
                    key: Some("img_e4_titled".to_string()),
                    ..Default::default()
                },
            ],
            raw: Some(serde_json::json!({
                "schema": "2.0",
                "body": {
                    "elements": [
                        {
                            "tag": "markdown",
                            "content": concat!(
                                "Literal inline: `![ignored](img_e4_nested)` and `<b>kept</b>`\n",
                                "~~~html\n",
                                "![fenced](img_e4_angle)\n",
                                "~~~\n",
                                "![[P1] metric](img_e4_nested)\n",
                                "![angle](<img_e4_angle>)\n",
                                "![titled](img_e4_titled \"chart title\")"
                            )
                        }
                    ]
                }
            })),
            ..Default::default()
        };
        let mc = map_card_content(&doc, &[], "u_self", None, None);
        assert_eq!(mc.validate(), Ok(()));
        let ContentBlock::Card { card } = &mc.blocks[0] else { panic!("expected Card") };

        assert!(
            matches!(&card.body[0], ContentBlock::Paragraph { inlines } if inlines.iter().any(|n| matches!(n, InlineNode::Styled { flags, children } if flags.code && children == &[InlineNode::text("![ignored](img_e4_nested)")]))),
            "inline code image syntax must stay literal code: {:?}",
            card.body
        );
        assert!(
            matches!(&card.body[0], ContentBlock::Paragraph { inlines } if inlines.iter().any(|n| matches!(n, InlineNode::Styled { flags, children } if flags.code && children == &[InlineNode::text("<b>kept</b>")]))),
            "inline code raw tag must remain literal: {:?}",
            card.body
        );
        assert!(
            mc.plain_fallback.contains("![fenced](img_e4_angle)"),
            "tilde fence must protect image syntax from attachment extraction: {:?}",
            mc.plain_fallback
        );
        let atts: Vec<(&str, Option<&str>)> = card
            .body
            .iter()
            .filter_map(|b| match b {
                ContentBlock::Attachment { attachment } => {
                    Some((attachment.asset_id.as_str(), attachment.caption.as_deref()))
                }
                _ => None,
            })
            .collect();
        assert_eq!(
            atts,
            vec![
                ("med_e4_nested", Some("[P1] metric")),
                ("med_e4_angle", Some("angle")),
                ("med_e4_titled", Some("titled")),
            ]
        );
    }
}
