//! Deterministic, single-pass Markdown adapter for Feishu / Lark `post` messages.
//!
//! When sending as the signed-in human user (`openlark` -> `openlark-gateway` `Content::Post`),
//! `openlark-gateway` encodes the body into a single `tag::MARKDOWN` (`49`) element (porting Open
//! Lark `encodeMarkdownRichText`), or plain `tag::TEXT` runs when `mentions` are present. In
//! production, Lark's post renderer leaves GFM tables (`|---|`), headings (`#`), task checkboxes,
//! footnotes, and raw HTML unrendered or noisy. This module degrades unsupported constructs into
//! post-supported Markdown in a single O(n) pass over `pulldown-cmark` events, returning
//! `Cow::Borrowed` without string allocation when no rewrite is needed.

use std::borrow::Cow;
use std::ops::Range;

use pulldown_cmark::{CodeBlockKind, Event, HeadingLevel, LinkType, Options, Parser, Tag, TagEnd};

/// Maximum number of columns formatted inline as a single bullet item (`- 列名：值；列名：值`).
///
/// Tables wider than 4 columns split each data row into a standalone mini-paragraph (`列名：值` one
/// per line) because 5+ `key：value；` pairs wrap into hard-to-scan multi-line bullets inside
/// Feishu desktop/mobile chat bubbles (~360–520 px wide).
pub const MAX_INLINE_TABLE_COLUMNS: usize = 4;

/// Full-width colon separating column header and cell value in degraded table rows.
const TABLE_KEY_VALUE_SEP: &str = "：";

/// Full-width semicolon separating cells in compact (`<= 4` column) table rows.
const TABLE_INLINE_CELL_SEP: &str = "；";

/// Unicode ballot box used to degrade unchecked GFM task list markers (`- [ ]`).
const TASK_UNCHECKED_MARKER: &str = "☐";

/// Unicode checked ballot box used to degrade checked GFM task list markers (`- [x]` / `- [X]`).
const TASK_CHECKED_MARKER: &str = "☑";

/// Output buffer headroom divisor (`input.len() + input.len() / 2` = 1.5x) reserved once on slow
/// path entry so repeating column headers in converted tables avoids repeated reallocations.
const OUTPUT_HEADROOM_DIVISOR: usize = 2;

/// Minimum backtick fence length when converting indented code blocks into fenced code blocks.
const MIN_CODE_FENCE_BACKTICKS: usize = 3;

/// Maximum byte length of HTML tag names matched against [`KNOWN_HTML_TAGS`]; stack-allocated to
/// avoid per-tag heap allocations during HTML scanning.
const MAX_HTML_TAG_NAME_BYTES: usize = 16;

/// `pulldown-cmark` extensions enabled for Feishu post adaptation.
///
/// Uses GFM tables, strikethrough, task lists, and GitHub-compatible footnotes (`ENABLE_FOOTNOTES`,
/// leaving undefined `[^foo]` as literal text). Smart punctuation is intentionally omitted so
/// user punctuation (`--`, `---`, `...`, quotes) is never altered.
const PARSER_OPTIONS: Options = Options::ENABLE_TABLES
    .union(Options::ENABLE_STRIKETHROUGH)
    .union(Options::ENABLE_TASKLISTS)
    .union(Options::ENABLE_FOOTNOTES);

/// Sorted lowercase HTML element names from the WHATWG HTML Living Standard (plus legacy HTML
/// formatting elements still emitted in rich text) recognized inside paired HTML tags or closed
/// void elements (`br`, `hr`, `img`).
///
/// Unrecognized tags (such as Rust generics `Vec<String>` or Feishu `<at user_id="...">` elements),
/// unpaired non-void tags (e.g. `<title>`, `<S>`, `<P>`), and standalone non-`br`/`hr`/`img` void
/// placeholders (e.g. `<link>`, `<source>`, `<input>`) are preserved verbatim.
const KNOWN_HTML_TAGS: &[&str] = &[
    "a",
    "abbr",
    "address",
    "area",
    "article",
    "aside",
    "audio",
    "b",
    "base",
    "basefont",
    "bdi",
    "bdo",
    "blockquote",
    "body",
    "br",
    "button",
    "canvas",
    "caption",
    "center",
    "cite",
    "code",
    "col",
    "colgroup",
    "data",
    "datalist",
    "dd",
    "del",
    "details",
    "dfn",
    "dialog",
    "dir",
    "div",
    "dl",
    "dt",
    "em",
    "embed",
    "fieldset",
    "figcaption",
    "figure",
    "font",
    "footer",
    "form",
    "frame",
    "frameset",
    "h1",
    "h2",
    "h3",
    "h4",
    "h5",
    "h6",
    "head",
    "header",
    "hgroup",
    "hr",
    "html",
    "i",
    "iframe",
    "img",
    "input",
    "ins",
    "kbd",
    "label",
    "legend",
    "li",
    "link",
    "main",
    "map",
    "mark",
    "menu",
    "menuitem",
    "meta",
    "meter",
    "nav",
    "noframes",
    "noscript",
    "object",
    "ol",
    "optgroup",
    "option",
    "output",
    "p",
    "param",
    "picture",
    "pre",
    "progress",
    "q",
    "rp",
    "rt",
    "ruby",
    "s",
    "samp",
    "script",
    "search",
    "section",
    "select",
    "slot",
    "small",
    "source",
    "span",
    "strike",
    "strong",
    "style",
    "sub",
    "summary",
    "sup",
    "svg",
    "table",
    "tbody",
    "td",
    "template",
    "textarea",
    "tfoot",
    "th",
    "thead",
    "time",
    "title",
    "tr",
    "track",
    "u",
    "ul",
    "var",
    "video",
    "wbr",
];

/// Sorted HTML void elements (no closing tag exists in HTML). Only `br`, `hr`, and attributed
/// `img` are rewritten; other void names (`link`, `source`, `input`, etc.) stay verbatim so
/// technical placeholders are not silently stripped.
const VOID_HTML_TAGS: &[&str] = &[
    "area", "base", "basefont", "br", "col", "embed", "frame", "hr", "img", "input", "link", "meta", "param", "source",
    "track", "wbr",
];

/// Sorted block-level HTML tags whose adjacent boundaries insert a line break when stripped on
/// the same source line so sibling blocks (`<div>A</div><div>B</div>`) never glue together.
const BLOCK_SEP_HTML_TAGS: &[&str] = &[
    "address",
    "article",
    "aside",
    "blockquote",
    "caption",
    "dd",
    "details",
    "dialog",
    "div",
    "dl",
    "dt",
    "figcaption",
    "figure",
    "footer",
    "form",
    "h1",
    "h2",
    "h3",
    "h4",
    "h5",
    "h6",
    "header",
    "hgroup",
    "li",
    "main",
    "nav",
    "ol",
    "p",
    "pre",
    "section",
    "summary",
    "table",
    "tbody",
    "tfoot",
    "thead",
    "tr",
    "ul",
];

/// Counters of structural rewrites performed during a single [`adapt_post_markdown_with_stats`]
/// pass, used for telemetry and deciding whether plain-paragraph payloads must be promoted to
/// `Content::Post`.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct AdaptStats {
    pub tables: usize,
    pub headings: usize,
    pub task_items: usize,
    pub footnotes: usize,
    pub html_nodes: usize,
    pub indented_code_blocks: usize,
    pub images: usize,
    pub email_autolinks: usize,
}

impl AdaptStats {
    /// Returns `true` if any construct in the document triggered adaptation.
    pub fn any(&self) -> bool {
        self.tables > 0
            || self.headings > 0
            || self.task_items > 0
            || self.footnotes > 0
            || self.html_nodes > 0
            || self.indented_code_blocks > 0
            || self.images > 0
            || self.email_autolinks > 0
    }

    /// Returns `true` when an originally plain (`!has_rich`) message contains constructs whose
    /// degraded output requires `Content::Post` rendering rather than plain `Content::Text`.
    ///
    /// Indented code blocks, email autolinks (`<ops@example.com>` -> `ops@example.com`), and
    /// task markers (`- [ ]` -> `- ☐`) are excluded so plain text without real rich blocks stays
    /// `Content::Text` verbatim rather than accidentally enabling Markdown parsing on `_` or `*`.
    pub fn has_plain_promotion_rewrite(&self) -> bool {
        self.tables > 0 || self.headings > 0 || self.footnotes > 0 || self.html_nodes > 0 || self.images > 0
    }
}

/// Adapts outbound Markdown to the subset rendered by Feishu `post` messages.
///
/// Fast path: when `pulldown-cmark` yields no unsupported constructs, returns `Cow::Borrowed(input)`
/// without allocating a new output `String`.
pub fn adapt_post_markdown(input: &str) -> Cow<'_, str> {
    adapt_post_markdown_with_stats(input).0
}

#[derive(Clone, Copy, Default)]
struct ContainerDepth {
    blockquote: usize,
    list: usize,
    footnote: usize,
}

impl ContainerDepth {
    #[inline]
    fn has_prefix(self) -> bool {
        self.blockquote > 0 || self.list > 0 || self.footnote > 0
    }
}

/// Adapts outbound Markdown to the subset rendered by Feishu `post` messages and returns typed
/// rewrite counts.
pub fn adapt_post_markdown_with_stats(input: &str) -> (Cow<'_, str>, AdaptStats) {
    let mut stats = AdaptStats::default();
    if input.is_empty() {
        return (Cow::Borrowed(input), stats);
    }

    let mut iter = Parser::new_ext(input, PARSER_OPTIONS).into_offset_iter();
    let mut out: Option<String> = None;
    let mut cursor: usize = 0;
    let mut containers = ContainerDepth::default();
    let mut trailing_removed = false;

    // Reusable scratch buffers allocated lazily only when a slow-path construct appears.
    let mut table_buf = String::new();
    let mut header_spans: Vec<Range<usize>> = Vec::new();
    let mut cell_spans: Vec<Range<usize>> = Vec::new();
    let mut scratch = String::new();
    let mut prefix_scratch = String::new();
    let mut html_block_tokens: Vec<HtmlBlockToken> = Vec::new();
    let mut html_block_actions: Vec<BlockHtmlAction> = Vec::new();
    let mut pending_event: Option<(Event<'_>, Range<usize>)> = None;
    let mut in_link_depth = 0usize;

    while let Some((event, range)) = pending_event.take().or_else(|| iter.next()) {
        match event {
            Event::Start(Tag::BlockQuote(_)) => {
                containers.blockquote += 1;
            }
            Event::End(TagEnd::BlockQuote(_)) => {
                containers.blockquote = containers.blockquote.saturating_sub(1);
            }
            Event::Start(Tag::List(_)) => {
                containers.list += 1;
            }
            Event::End(TagEnd::List(_)) => {
                containers.list = containers.list.saturating_sub(1);
            }
            Event::Start(Tag::CodeBlock(CodeBlockKind::Fenced(_))) => {
                trailing_removed = false;
                skip_nested_tag(&mut iter, TagEnd::CodeBlock);
            }
            Event::Start(Tag::CodeBlock(CodeBlockKind::Indented)) => {
                trailing_removed = false;
                stats.indented_code_blocks += 1;
                rewrite_indented_code_block(
                    input,
                    range,
                    &mut iter,
                    &mut out,
                    &mut cursor,
                    containers,
                    &mut scratch,
                    &mut prefix_scratch,
                );
            }
            Event::Start(Tag::Heading { .. }) => {
                stats.headings += 1;
                let kept = rewrite_heading(
                    input,
                    range,
                    &mut iter,
                    &mut out,
                    &mut cursor,
                    containers,
                    &mut stats,
                    &mut scratch,
                );
                trailing_removed = !kept;
            }
            Event::Start(Tag::Table(alignments)) => {
                stats.tables += 1;
                let kept = rewrite_table(
                    input,
                    range,
                    alignments.len(),
                    &mut iter,
                    &mut out,
                    &mut cursor,
                    containers,
                    &mut stats,
                    &mut table_buf,
                    &mut header_spans,
                    &mut cell_spans,
                    &mut prefix_scratch,
                );
                trailing_removed = !kept;
            }
            Event::TaskListMarker(checked) => {
                trailing_removed = false;
                stats.task_items += 1;
                let buf = ensure_out(&mut out, input, &mut cursor, range.start);
                buf.push_str(if checked { TASK_CHECKED_MARKER } else { TASK_UNCHECKED_MARKER });
                cursor = range.end;
            }
            Event::FootnoteReference(label) => {
                trailing_removed = false;
                stats.footnotes += 1;
                let buf = ensure_out(&mut out, input, &mut cursor, range.start);
                buf.push('[');
                buf.push_str(&label);
                buf.push(']');
                cursor = range.end;
            }
            Event::Start(Tag::FootnoteDefinition(label)) => {
                containers.footnote += 1;
                trailing_removed = false;
                stats.footnotes += 1;
                let buf = ensure_out(&mut out, input, &mut cursor, range.start);
                buf.push('[');
                buf.push_str(&label);
                buf.push(']');
                let slice = &input[range.start..range.end];
                let marker_end = slice.find("]:").map_or(range.end, |rel| range.start + rel + 2);
                cursor = collapse_footnote_break(input, buf, marker_end, range.end);
            }
            Event::End(TagEnd::FootnoteDefinition) => {
                containers.footnote = containers.footnote.saturating_sub(1);
            }
            Event::Start(Tag::HtmlBlock) => {
                let kept = rewrite_html_block(
                    input,
                    range,
                    &mut iter,
                    &mut out,
                    &mut cursor,
                    containers,
                    &mut stats,
                    &mut scratch,
                    &mut prefix_scratch,
                    &mut html_block_tokens,
                    &mut html_block_actions,
                );
                if let Some(has_output) = kept {
                    trailing_removed = !has_output;
                } else {
                    trailing_removed = false;
                }
            }
            Event::InlineHtml(raw) => {
                if let Some((_, true)) = classify_standalone_or_open_inline_html(input, &raw, range.start) {
                    let mut chunk = vec![(Event::InlineHtml(raw), range)];
                    pending_event = collect_top_level_inline_chunk(&mut iter, &mut chunk);
                    let mut actions = resolve_inline_html_actions(input, &chunk, in_link_depth > 0);
                    let mut chunk_iter = chunk.into_iter().enumerate();
                    while let Some((cur_idx, (cev, crange))) = chunk_iter.next() {
                        match cev {
                            Event::InlineHtml(craw) => {
                                let act = std::mem::replace(&mut actions[cur_idx], InlineHtmlAction::Preserve);
                                apply_top_level_inline_html(
                                    &craw,
                                    crange,
                                    act,
                                    &mut out,
                                    input,
                                    &mut cursor,
                                    containers,
                                    &mut stats,
                                    &mut prefix_scratch,
                                    &mut trailing_removed,
                                    in_link_depth > 0,
                                );
                            }
                            other => {
                                handle_top_level_non_html_inline_event(
                                    other,
                                    crange,
                                    &mut chunk_iter,
                                    input,
                                    &mut out,
                                    &mut cursor,
                                    &mut stats,
                                    &mut scratch,
                                    &mut in_link_depth,
                                    &mut trailing_removed,
                                );
                            }
                        }
                    }
                } else if let Some((act, false)) = classify_standalone_or_open_inline_html(input, &raw, range.start) {
                    apply_top_level_inline_html(
                        &raw,
                        range,
                        act,
                        &mut out,
                        input,
                        &mut cursor,
                        containers,
                        &mut stats,
                        &mut prefix_scratch,
                        &mut trailing_removed,
                        in_link_depth > 0,
                    );
                } else {
                    trailing_removed = false;
                }
            }
            Event::Start(Tag::Link { link_type: LinkType::Email, dest_url, .. }) => {
                trailing_removed = false;
                rewrite_email_autolink(range, &dest_url, &mut iter, &mut out, input, &mut cursor, &mut stats);
            }
            Event::Start(Tag::Link { .. }) => {
                in_link_depth += 1;
                trailing_removed = false;
            }
            Event::End(TagEnd::Link) => {
                in_link_depth = in_link_depth.saturating_sub(1);
            }
            Event::Start(Tag::Image { dest_url, .. }) => {
                trailing_removed = false;
                rewrite_image(
                    range,
                    &dest_url,
                    &mut iter,
                    &mut out,
                    input,
                    &mut cursor,
                    &mut stats,
                    &mut scratch,
                    in_link_depth > 0,
                );
            }
            Event::Text(_) | Event::Code(_) | Event::Rule | Event::Start(Tag::Paragraph) => {
                trailing_removed = false;
            }
            _ => {}
        }
    }

    let Some(mut buf) = out else {
        return (Cow::Borrowed(input), stats);
    };

    if cursor < input.len() {
        buf.push_str(&input[cursor..]);
    }
    if trailing_removed {
        trim_trailing_removed_blank_lines(input, &mut buf);
    }

    (Cow::Owned(buf), stats)
}

#[inline]
fn ensure_out<'a>(out: &'a mut Option<String>, input: &str, cursor: &mut usize, flush_until: usize) -> &'a mut String {
    let flush_to = flush_until.min(input.len());
    let buf = out.get_or_insert_with(|| {
        String::with_capacity(input.len().saturating_add(input.len() / OUTPUT_HEADROOM_DIVISOR))
    });
    if *cursor < flush_to {
        buf.push_str(&input[*cursor..flush_to]);
        *cursor = flush_to;
    }
    buf
}

fn skip_nested_tag<'a, I>(iter: &mut I, target_end: TagEnd)
where
    I: Iterator<Item = (Event<'a>, Range<usize>)>,
{
    let mut depth = 1usize;
    for (ev, _) in iter {
        match ev {
            Event::Start(_) => depth += 1,
            Event::End(end) => {
                depth = depth.saturating_sub(1);
                if depth == 0 && end == target_end {
                    break;
                }
            }
            _ => {}
        }
    }
}

const FOOTNOTE_CONTINUATION_COLUMNS: usize = 4;
const FOOTNOTE_CODE_INDENT_COLUMNS: usize = FOOTNOTE_CONTINUATION_COLUMNS * 2;

/// If a footnote definition starts on a new indented line (`[^1]:\n    body`), collapses that
/// line break + horizontal indent to a single space so `[1]` and `body` stay on the same line,
/// except when the next line begins a blockquote, list item, or indented code block. Also inserts
/// a space when `[^1]:body` omitted whitespace after the colon.
fn collapse_footnote_break(input: &str, buf: &mut String, marker_end: usize, def_end: usize) -> usize {
    let tail = &input[marker_end..def_end];
    if !tail.starts_with([' ', '\t', '\r', '\n']) && marker_end < def_end {
        buf.push(' ');
        return marker_end;
    }

    let horiz = tail.bytes().take_while(|&b| b == b' ' || b == b'\t').count();
    let after_horiz = &tail[horiz..];
    let eol_len = if after_horiz.starts_with("\r\n") {
        2
    } else if after_horiz.starts_with('\n') {
        1
    } else {
        return marker_end;
    };

    let next_line = &after_horiz[eol_len..];
    let mut next_indent_bytes = 0usize;
    let mut next_indent_cols = 0usize;
    for b in next_line.bytes() {
        match b {
            b' ' => {
                next_indent_bytes += 1;
                next_indent_cols += 1;
            }
            b'\t' => {
                next_indent_bytes += 1;
                next_indent_cols += FOOTNOTE_CONTINUATION_COLUMNS - (next_indent_cols % FOOTNOTE_CONTINUATION_COLUMNS);
            }
            _ => break,
        }
    }
    let after_eol = marker_end + horiz + eol_len + next_indent_bytes;
    if after_eol >= def_end || matches!(input.as_bytes()[after_eol], b'\n' | b'\r') {
        return marker_end;
    }

    if next_indent_cols >= FOOTNOTE_CODE_INDENT_COLUMNS || starts_with_block_marker(&input[after_eol..def_end]) {
        return marker_end;
    }

    buf.push(' ');
    after_eol
}

fn starts_with_block_marker(slice: &str) -> bool {
    let bytes = slice.as_bytes();
    if bytes.first() == Some(&b'>') {
        return true;
    }
    if matches!(bytes.first(), Some(b'-' | b'+' | b'*')) && matches!(bytes.get(1), Some(b' ' | b'\t')) {
        return true;
    }
    let digits = bytes.iter().take_while(|b| b.is_ascii_digit()).count();
    digits > 0 && matches!(bytes.get(digits), Some(b'.' | b')')) && matches!(bytes.get(digits + 1), Some(b' ' | b'\t'))
}

fn trailing_eol(slice: &str) -> &'static str {
    if slice.ends_with("\r\n") {
        "\r\n"
    } else if slice.ends_with('\n') {
        "\n"
    } else {
        ""
    }
}

fn trim_ascii_horiz(s: &str) -> &str {
    s.trim_matches(|c| c == ' ' || c == '\t')
}

/// Computes the line-continuation prefix for multi-line blocks inside blockquotes or list items.
///
/// `line_start..block_start` is the exact source slice from the start of the block's first line to
/// `block_start`. When `list_depth > 0`, ASCII list markers (`-`, `*`, `+`, digits + `.`/`)`) are
/// replaced with spaces so subsequent lines align under the list item rather than starting new
/// list items.
fn build_continuation_prefix<'a>(
    input: &'a str,
    block_start: usize,
    containers: ContainerDepth,
    scratch: &'a mut String,
) -> &'a str {
    scratch.clear();
    if !containers.has_prefix() {
        return "";
    }
    let line_start = input[..block_start].rfind('\n').map_or(0, |idx| idx + 1);
    let raw = &input[line_start..block_start];
    if containers.list == 0 {
        return raw;
    }
    scratch.reserve(raw.len());
    let bytes = raw.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if matches!(b, b'-' | b'*' | b'+') {
            scratch.push(' ');
            i += 1;
        } else if b.is_ascii_digit() {
            let start = i;
            while i < bytes.len() && bytes[i].is_ascii_digit() {
                i += 1;
            }
            if i < bytes.len() && matches!(bytes[i], b'.' | b')') {
                for _ in start..=i {
                    scratch.push(' ');
                }
                i += 1;
            } else {
                scratch.push_str(&raw[start..i]);
            }
        } else {
            let ch = raw[i..].chars().next().expect("valid UTF-8 prefix");
            scratch.push(ch);
            i += ch.len_utf8();
        }
    }
    scratch.as_str()
}

/// Strips up to 4 columns of indented-code-block indentation from the end of `raw` (which spans
/// from `line_start` to the first content byte of an `IndentCodeBlock`), preserving any enclosing
/// blockquote/list prefix.
fn strip_code_block_indent(raw: &str) -> &str {
    let bytes = raw.as_bytes();
    if bytes.is_empty() {
        return raw;
    }
    if bytes[bytes.len() - 1] == b'\t' {
        let trim_spaces = raw[..bytes.len() - 1].bytes().rev().take(3).take_while(|&b| b == b' ').count();
        return &raw[..bytes.len() - 1 - trim_spaces];
    }
    let trailing_spaces = bytes.iter().rev().take(4).take_while(|&&b| b == b' ').count();
    &raw[..bytes.len() - trailing_spaces]
}

fn longest_backtick_run(s: &str) -> usize {
    let mut max_run = 0usize;
    let mut cur_run = 0usize;
    for b in s.bytes() {
        if b == b'`' {
            cur_run += 1;
            if cur_run > max_run {
                max_run = cur_run;
            }
        } else {
            cur_run = 0;
        }
    }
    max_run
}

#[allow(clippy::too_many_arguments)]
fn rewrite_indented_code_block<'a, I>(
    input: &str,
    range: Range<usize>,
    iter: &mut I,
    out: &mut Option<String>,
    cursor: &mut usize,
    containers: ContainerDepth,
    scratch: &mut String,
    prefix_scratch: &mut String,
) where
    I: Iterator<Item = (Event<'a>, Range<usize>)>,
{
    scratch.clear();
    for (ev, _) in iter {
        match ev {
            Event::End(TagEnd::CodeBlock) => break,
            Event::Text(chunk) => scratch.push_str(&chunk),
            _ => {}
        }
    }

    let line_start = input[..range.start].rfind('\n').map_or(0, |idx| idx + 1);
    let (flush_until, cont_prefix) = if !containers.has_prefix() {
        (line_start, "")
    } else {
        let first_line = strip_code_block_indent(&input[line_start..range.start]);
        let flush_to = line_start + first_line.len();
        let cont = build_continuation_prefix(input, flush_to, containers, prefix_scratch);
        (flush_to, cont)
    };

    let buf = ensure_out(out, input, cursor, flush_until);
    // Advance past the 4-column code indent on the opening line when flush stopped before range.start.
    *cursor = range.end;

    let fence_len = longest_backtick_run(scratch).max(MIN_CODE_FENCE_BACKTICKS - 1) + 1;
    for _ in 0..fence_len {
        buf.push('`');
    }
    buf.push('\n');

    let body = scratch.as_str();
    let had_trailing_nl = body.ends_with('\n');
    let body_no_last_nl = body.strip_suffix('\n').unwrap_or(body);
    if !body_no_last_nl.is_empty() || had_trailing_nl {
        for (idx, line) in body_no_last_nl.split('\n').enumerate() {
            if idx > 0 {
                buf.push('\n');
            }
            buf.push_str(cont_prefix);
            buf.push_str(line);
        }
        buf.push('\n');
    }

    buf.push_str(cont_prefix);
    for _ in 0..fence_len {
        buf.push('`');
    }
    let range_end = range.end;
    buf.push_str(trailing_eol(&input[range]));
    *cursor = range_end;
}

/// Consumes one adjacent blank line after a removed block so neither leading nor adjacent
/// paragraph separators leave duplicate blank lines.
fn collapse_blank_line_after_removal(input: &str, buf: &str, cursor: &mut usize) {
    if buf.is_empty() || buf.ends_with("\n\n") || buf.ends_with("\r\n\r\n") {
        if input[*cursor..].starts_with("\r\n") {
            *cursor += 2;
        } else if input[*cursor..].starts_with('\n') {
            *cursor += 1;
        }
    }
}

/// Rewinds any container-only prefix already flushed for `block_out_start`'s line, advances
/// `cursor` past `range.end`, and collapses redundant surrounding blank lines.
fn finalize_empty_block_removal(
    input: &str,
    range_end: usize,
    buf: &mut String,
    buf_len_before: usize,
    cursor: &mut usize,
    containers: ContainerDepth,
) {
    if containers.has_prefix() {
        let line_start = buf[buf_len_before..].rfind('\n').map_or(buf_len_before, |idx| buf_len_before + idx + 1);
        if line_start >= buf_len_before {
            buf.truncate(line_start);
        }
    }
    *cursor = range_end;
    collapse_blank_line_after_removal(input, buf, cursor);
}

fn consume_removed_block(
    input: &str,
    range: Range<usize>,
    out: &mut Option<String>,
    cursor: &mut usize,
    containers: ContainerDepth,
) {
    let flush_to =
        if containers.has_prefix() { input[..range.start].rfind('\n').map_or(0, |idx| idx + 1) } else { range.start };
    let buf = ensure_out(out, input, cursor, flush_to);
    *cursor = range.end;
    collapse_blank_line_after_removal(input, buf, cursor);
}

fn trim_trailing_removed_blank_lines(input: &str, buf: &mut String) {
    let eol = trailing_eol(input);
    loop {
        if buf.ends_with("\r\n\r\n") || buf.ends_with("\n>") {
            buf.truncate(buf.len() - 2);
        } else if buf.ends_with("\n\n") {
            buf.truncate(buf.len() - 1);
        } else if buf.ends_with("\n> ") || buf.ends_with("\n>\n") {
            buf.truncate(buf.len() - 2);
        } else if buf.ends_with("\n> \n") || buf.ends_with("\n>\r\n") {
            buf.truncate(buf.len() - 3);
        } else if buf.ends_with("\n> \r\n") {
            buf.truncate(buf.len() - 4);
        } else {
            break;
        }
    }
    if buf.bytes().all(|b| matches!(b, b' ' | b'\t' | b'\r' | b'\n' | b'>')) {
        buf.clear();
        return;
    }
    if eol.is_empty() {
        while buf.ends_with(['\n', '\r']) {
            buf.pop();
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum InlineMode {
    Heading,
    TableCell,
}

#[allow(clippy::too_many_arguments)]
fn rewrite_heading<'a, I>(
    input: &str,
    range: Range<usize>,
    iter: &mut I,
    out: &mut Option<String>,
    cursor: &mut usize,
    containers: ContainerDepth,
    stats: &mut AdaptStats,
    scratch: &mut String,
) -> bool
where
    I: Iterator<Item = (Event<'a>, Range<usize>)>,
{
    scratch.clear();
    let _ = render_inline_events(
        input,
        iter,
        scratch,
        InlineMode::Heading,
        true,
        range.start,
        TagEnd::Heading(HeadingLevel::H1),
        true,
        false,
        stats,
    );
    let trimmed = trim_ascii_horiz(scratch);
    if trimmed.is_empty() {
        consume_removed_block(input, range, out, cursor, containers);
        return false;
    }

    let buf = ensure_out(out, input, cursor, range.start);
    buf.push_str("**");
    buf.push_str(trimmed);
    buf.push_str("**");
    let range_end = range.end;
    buf.push_str(trailing_eol(&input[range]));
    *cursor = range_end;
    true
}

#[allow(clippy::too_many_arguments)]
fn rewrite_table<'a, I>(
    input: &str,
    table_range: Range<usize>,
    alignment_cols: usize,
    iter: &mut I,
    out: &mut Option<String>,
    cursor: &mut usize,
    containers: ContainerDepth,
    stats: &mut AdaptStats,
    table_buf: &mut String,
    header_spans: &mut Vec<Range<usize>>,
    cell_spans: &mut Vec<Range<usize>>,
    prefix_scratch: &mut String,
) -> bool
where
    I: Iterator<Item = (Event<'a>, Range<usize>)>,
{
    table_buf.clear();
    header_spans.clear();
    cell_spans.clear();
    if header_spans.capacity() < alignment_cols {
        header_spans.reserve(alignment_cols);
        cell_spans.reserve(alignment_cols);
    }

    let buf_len_before = out.as_ref().map_or(0, String::len);
    let _ = ensure_out(out, input, cursor, table_range.start);
    let cont_prefix = build_continuation_prefix(input, table_range.start, containers, prefix_scratch);
    let blank_line_prefix = cont_prefix.trim_end_matches([' ', '\t']);

    let mut header_buf_end = 0usize;
    let mut col_count = alignment_cols;
    let mut emitted_rows = 0usize;
    let mut in_head = false;

    while let Some((ev, ev_range)) = iter.next() {
        match ev {
            Event::End(TagEnd::Table) => break,
            Event::Start(Tag::TableHead) => {
                in_head = true;
            }
            Event::End(TagEnd::TableHead) => {
                in_head = false;
                header_buf_end = table_buf.len();
                col_count = col_count.max(header_spans.len());
            }
            Event::Start(Tag::TableRow) => {
                cell_spans.clear();
                table_buf.truncate(header_buf_end);
            }
            Event::Start(Tag::TableCell) => {
                let raw_start = table_buf.len();
                let _ = render_inline_events(
                    input,
                    iter,
                    table_buf,
                    InlineMode::TableCell,
                    false,
                    ev_range.start,
                    TagEnd::TableCell,
                    false,
                    false,
                    stats,
                );
                let raw_cell = &table_buf[raw_start..];
                let lead = raw_cell.bytes().take_while(|&b| b == b' ' || b == b'\t').count();
                let tail = raw_cell.bytes().rev().take_while(|&b| b == b' ' || b == b'\t').count();
                let trimmed_span = if lead + tail >= raw_cell.len() {
                    raw_start..raw_start
                } else {
                    (raw_start + lead)..(table_buf.len() - tail)
                };
                if in_head {
                    header_spans.push(trimmed_span);
                } else {
                    cell_spans.push(trimmed_span);
                }
            }
            Event::End(TagEnd::TableRow) => {
                if cell_spans.iter().all(Range::is_empty) {
                    continue;
                }
                let buf = out.as_mut().expect("output initialized before table body");
                let multiline = col_count > MAX_INLINE_TABLE_COLUMNS;
                if !multiline {
                    if emitted_rows > 0 {
                        buf.push('\n');
                        buf.push_str(cont_prefix);
                    }
                    buf.push_str("- ");
                } else if emitted_rows > 0 {
                    buf.push('\n');
                    buf.push_str(blank_line_prefix);
                    buf.push('\n');
                    buf.push_str(cont_prefix);
                }
                let mut emitted_cells = 0usize;
                for (col_idx, val_span) in cell_spans.iter().enumerate() {
                    if val_span.is_empty() {
                        continue;
                    }
                    if emitted_cells > 0 {
                        if !multiline {
                            buf.push_str(TABLE_INLINE_CELL_SEP);
                        } else {
                            buf.push('\n');
                            buf.push_str(cont_prefix);
                        }
                    }
                    if let Some(h_span) = header_spans.get(col_idx)
                        && !h_span.is_empty()
                    {
                        buf.push_str(&table_buf[h_span.clone()]);
                        buf.push_str(TABLE_KEY_VALUE_SEP);
                    }
                    buf.push_str(&table_buf[val_span.clone()]);
                    emitted_cells += 1;
                }
                emitted_rows += 1;
            }
            _ => {}
        }
    }

    let table_end = table_range.end;
    let buf = out.as_mut().expect("output initialized");
    if emitted_rows == 0 {
        let mut emitted_headers = 0usize;
        for h_span in header_spans.iter() {
            if h_span.is_empty() {
                continue;
            }
            if emitted_headers > 0 {
                buf.push_str(TABLE_INLINE_CELL_SEP);
            }
            buf.push_str(&table_buf[h_span.clone()]);
            emitted_headers += 1;
        }
        if emitted_headers == 0 {
            finalize_empty_block_removal(input, table_end, buf, buf_len_before, cursor, containers);
            return false;
        }
        buf.push_str(trailing_eol(&input[table_range]));
        *cursor = table_end;
        return true;
    }

    buf.push_str(trailing_eol(&input[table_range]));
    *cursor = table_end;
    true
}

/// Renders inline events inside a `Heading`, `TableCell`, or `Link` label using source slices from
/// `input`, returning `(last_child_end, end_event_end)`.
#[allow(clippy::too_many_arguments)]
fn render_inline_events<'a, I>(
    input: &str,
    iter: &mut I,
    dst: &mut String,
    mode: InlineMode,
    strip_strong: bool,
    parent_start: usize,
    stop_tag: TagEnd,
    match_any_heading: bool,
    inside_link_label: bool,
    stats: &mut AdaptStats,
) -> (usize, usize)
where
    I: Iterator<Item = (Event<'a>, Range<usize>)>,
{
    render_inline_events_inner(
        input,
        iter,
        dst,
        mode,
        strip_strong,
        parent_start,
        stop_tag,
        match_any_heading,
        inside_link_label,
        stats,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
fn render_inline_events_inner<'a, I>(
    input: &str,
    iter: &mut I,
    dst: &mut String,
    mode: InlineMode,
    strip_strong: bool,
    parent_start: usize,
    stop_tag: TagEnd,
    match_any_heading: bool,
    inside_link_label: bool,
    stats: &mut AdaptStats,
    resolved_html: Option<&[(usize, InlineHtmlAction)]>,
) -> (usize, usize)
where
    I: Iterator<Item = (Event<'a>, Range<usize>)>,
{
    let mut prev_end = parent_start;
    let mut alt_scratch = String::new();

    while let Some((ev, range)) = iter.next() {
        match ev {
            Event::End(end) if (match_any_heading && matches!(end, TagEnd::Heading(_))) || end == stop_tag => {
                return (prev_end, range.end);
            }
            Event::Text(text) => {
                // `pulldown-cmark` sets `range.start` after any backslash escape byte; check the
                // gap since `prev_end` so `\*` / `\|` / `\\` are handled deterministically.
                if range.start > prev_end {
                    let gap = &input.as_bytes()[prev_end..range.start];
                    let trailing_bs = gap.iter().rev().take_while(|&&b| b == b'\\').count();
                    if trailing_bs % 2 == 1 && !(mode == InlineMode::TableCell && text.starts_with('|')) {
                        dst.push('\\');
                    }
                }
                let raw = input.get(range.clone()).unwrap_or("");
                if (raw.starts_with('&') && raw.ends_with(';') && raw != text.as_ref()) || raw == text.as_ref() {
                    dst.push_str(raw);
                } else {
                    dst.push_str(&text);
                }
                prev_end = prev_end.max(range.end);
            }
            Event::Code(code) => {
                let raw = input.get(range.clone()).unwrap_or("");
                if mode == InlineMode::TableCell && raw.contains("\\|") {
                    write_code_span(dst, &code);
                } else if !raw.is_empty() {
                    dst.push_str(raw);
                } else {
                    write_code_span(dst, &code);
                }
                prev_end = prev_end.max(range.end);
            }
            Event::SoftBreak | Event::HardBreak => {
                dst.push(' ');
                prev_end = prev_end.max(range.end);
            }
            Event::Start(Tag::Strong) => {
                if !strip_strong {
                    dst.push_str("**");
                }
                prev_end = range.start;
            }
            Event::End(TagEnd::Strong) => {
                if !strip_strong {
                    dst.push_str("**");
                }
                prev_end = prev_end.max(range.end);
            }
            Event::Start(Tag::Emphasis) => {
                dst.push('*');
                prev_end = range.start;
            }
            Event::End(TagEnd::Emphasis) => {
                dst.push('*');
                prev_end = prev_end.max(range.end);
            }
            Event::Start(Tag::Strikethrough) => {
                dst.push_str("~~");
                prev_end = range.start;
            }
            Event::End(TagEnd::Strikethrough) => {
                dst.push_str("~~");
                prev_end = prev_end.max(range.end);
            }
            Event::Start(Tag::Link { link_type, dest_url, .. }) => match link_type {
                LinkType::Email => {
                    stats.email_autolinks += 1;
                    skip_nested_tag(iter, TagEnd::Link);
                    dst.push_str(&dest_url);
                    prev_end = prev_end.max(range.end);
                }
                LinkType::Autolink => {
                    skip_nested_tag(iter, TagEnd::Link);
                    dst.push_str(input.get(range.clone()).unwrap_or(&dest_url));
                    prev_end = prev_end.max(range.end);
                }
                _ => {
                    if inside_link_label {
                        let (_, nested_end) = render_inline_events_inner(
                            input,
                            iter,
                            dst,
                            mode,
                            strip_strong,
                            range.start.saturating_add(1).min(range.end),
                            TagEnd::Link,
                            false,
                            true,
                            stats,
                            resolved_html,
                        );
                        prev_end = prev_end.max(nested_end).max(range.end);
                    } else {
                        dst.push('[');
                        let child_start = range.start.saturating_add(1).min(range.end);
                        let (last_child_end, _) = render_inline_events_inner(
                            input,
                            iter,
                            dst,
                            mode,
                            strip_strong,
                            child_start,
                            TagEnd::Link,
                            false,
                            true,
                            stats,
                            resolved_html,
                        );
                        let suffix_start = last_child_end.max(child_start).min(range.end);
                        let rest = &input[suffix_start..range.end];
                        if let Some(rel) = rest.find(']') {
                            dst.push_str(&rest[rel..]);
                        } else {
                            dst.push(']');
                            if !dest_url.is_empty() {
                                dst.push('(');
                                dst.push_str(&dest_url);
                                dst.push(')');
                            }
                        }
                        prev_end = prev_end.max(range.end);
                    }
                }
            },
            Event::Start(Tag::Image { dest_url, .. }) => {
                stats.images += 1;
                alt_scratch.clear();
                collect_image_alt(iter, &mut alt_scratch);
                format_degraded_image(dst, trim_ascii_horiz(&alt_scratch), &dest_url, inside_link_label);
                prev_end = prev_end.max(range.end);
            }
            Event::FootnoteReference(label) => {
                stats.footnotes += 1;
                dst.push('[');
                dst.push_str(&label);
                dst.push(']');
                prev_end = prev_end.max(range.end);
            }
            Event::TaskListMarker(checked) => {
                stats.task_items += 1;
                dst.push_str(if checked { TASK_CHECKED_MARKER } else { TASK_UNCHECKED_MARKER });
                prev_end = prev_end.max(range.end);
            }
            Event::InlineHtml(raw) => {
                if let Some(table) = resolved_html {
                    let act = lookup_resolved_inline_action(table, range.start);
                    apply_inline_html_to_string(&raw, act, dst, stats, inside_link_label);
                    prev_end = prev_end.max(range.end);
                } else if let Some((_, true)) = classify_standalone_or_open_inline_html(input, &raw, range.start) {
                    let mut tail = vec![(Event::InlineHtml(raw), range)];
                    let mut depth = 1usize;
                    for (ev_tail, range_tail) in iter {
                        let is_stop = match &ev_tail {
                            Event::Start(_) => {
                                depth += 1;
                                false
                            }
                            Event::End(end) => {
                                depth = depth.saturating_sub(1);
                                depth == 0
                                    && ((match_any_heading && matches!(end, TagEnd::Heading(_))) || *end == stop_tag)
                            }
                            _ => false,
                        };
                        tail.push((ev_tail, range_tail));
                        if is_stop {
                            break;
                        }
                    }
                    let actions = resolve_inline_html_actions(input, &tail, inside_link_label);
                    let resolved: Vec<(usize, InlineHtmlAction)> = tail
                        .iter()
                        .zip(actions)
                        .filter_map(|((ev_tail, range_tail), act)| {
                            matches!(ev_tail, Event::InlineHtml(_)).then_some((range_tail.start, act))
                        })
                        .collect();
                    let mut tail_iter = tail.into_iter();
                    return render_inline_events_inner(
                        input,
                        &mut tail_iter,
                        dst,
                        mode,
                        strip_strong,
                        prev_end,
                        stop_tag,
                        match_any_heading,
                        inside_link_label,
                        stats,
                        Some(&resolved),
                    );
                } else if let Some((act, false)) = classify_standalone_or_open_inline_html(input, &raw, range.start) {
                    apply_inline_html_to_string(&raw, act, dst, stats, inside_link_label);
                    prev_end = prev_end.max(range.end);
                } else {
                    dst.push_str(&raw);
                    prev_end = prev_end.max(range.end);
                }
            }
            Event::Start(_) | Event::End(_) => {}
            _ => {
                prev_end = prev_end.max(range.end);
            }
        }
    }
    (prev_end, prev_end)
}

fn write_code_span(dst: &mut String, code: &str) {
    let fence_len = longest_backtick_run(code) + 1;
    let needs_pad = code.starts_with('`')
        || code.ends_with('`')
        || (code.len() >= 2 && code.starts_with(' ') && code.ends_with(' ') && code.bytes().any(|b| b != b' '));
    for _ in 0..fence_len {
        dst.push('`');
    }
    if needs_pad {
        dst.push(' ');
    }
    dst.push_str(code);
    if needs_pad {
        dst.push(' ');
    }
    for _ in 0..fence_len {
        dst.push('`');
    }
}

fn collect_image_alt<'a, I>(iter: &mut I, alt: &mut String)
where
    I: Iterator<Item = (Event<'a>, Range<usize>)>,
{
    let mut depth = 1usize;
    for (ev, _) in iter {
        match ev {
            Event::Start(_) => depth += 1,
            Event::End(end) => {
                depth = depth.saturating_sub(1);
                if depth == 0 && end == TagEnd::Image {
                    break;
                }
            }
            Event::Text(t) | Event::Code(t) => alt.push_str(&t),
            Event::SoftBreak | Event::HardBreak => alt.push(' '),
            _ => {}
        }
    }
}

fn format_degraded_image(dst: &mut String, alt: &str, dest_url: &str, inside_link_label: bool) {
    let url = dest_url.trim();
    let is_http = url::Url::parse(url).is_ok_and(|parsed| matches!(parsed.scheme(), "http" | "https"));
    if is_http {
        if inside_link_label {
            if !alt.is_empty() {
                dst.push_str(alt);
            } else {
                dst.push_str(url);
            }
        } else if !alt.is_empty() {
            dst.push('[');
            dst.push_str(alt);
            dst.push_str("](");
            dst.push_str(url);
            dst.push(')');
        } else {
            dst.push_str(url);
        }
    } else if !alt.is_empty() && !url.is_empty() {
        dst.push_str(alt);
        dst.push_str(" (");
        dst.push_str(url);
        dst.push(')');
    } else if !alt.is_empty() {
        dst.push_str(alt);
    } else {
        dst.push_str(url);
    }
}

const _: () = assert!(KNOWN_HTML_TAGS.len() <= u8::MAX as usize);

#[derive(Clone, PartialEq, Eq)]
enum InlineHtmlAction {
    Preserve,
    Strip,
    LineBreak,
    Rule,
    Image,
    Emit(String),
}

enum ClassifiedHtmlUrl<'a> {
    UnsafeOrEmpty,
    ExternalHttp(&'a str),
    SafeOther(&'a str),
}

fn classify_html_url(raw: &str) -> ClassifiedHtmlUrl<'_> {
    let trimmed = trim_ascii_horiz(raw);
    if trimmed.is_empty() {
        return ClassifiedHtmlUrl::UnsafeOrEmpty;
    }
    match url::Url::parse(trimmed) {
        Ok(parsed) => {
            if matches!(parsed.scheme(), "http" | "https") {
                ClassifiedHtmlUrl::ExternalHttp(trimmed)
            } else if matches!(parsed.scheme(), "mailto" | "tel") {
                ClassifiedHtmlUrl::SafeOther(trimmed)
            } else {
                ClassifiedHtmlUrl::UnsafeOrEmpty
            }
        }
        Err(url::ParseError::RelativeUrlWithoutBase) => ClassifiedHtmlUrl::SafeOther(trimmed),
        Err(_) => ClassifiedHtmlUrl::UnsafeOrEmpty,
    }
}

struct ParsedHtmlTag<'a> {
    known_idx: u8,
    is_closing: bool,
    self_closing: bool,
    has_uppercase: bool,
    has_attrs: bool,
    raw: &'a str,
}

impl<'a> ParsedHtmlTag<'a> {
    #[inline]
    fn name(&self) -> &'static str {
        KNOWN_HTML_TAGS[usize::from(self.known_idx)]
    }

    #[inline]
    fn is_void(&self) -> bool {
        VOID_HTML_TAGS.binary_search(&self.name()).is_ok()
    }
}

#[inline]
fn preceded_by_ascii_ident(source: &str, byte_idx: usize) -> bool {
    source
        .as_bytes()
        .get(..byte_idx)
        .and_then(|s| s.last().copied())
        .is_some_and(|b| b.is_ascii_alphanumeric() || b == b'_')
}

#[inline]
fn is_likely_generic_open(tag: &ParsedHtmlTag<'_>, source: &str, byte_idx: usize) -> bool {
    !tag.is_closing
        && !tag.is_void()
        && !tag.has_attrs
        && tag.has_uppercase
        && preceded_by_ascii_ident(source, byte_idx)
}

fn parse_html_tag(raw: &str) -> Option<ParsedHtmlTag<'_>> {
    let trimmed = raw.trim();
    let bytes = trimmed.as_bytes();
    if bytes.len() < 3 || bytes[0] != b'<' || bytes[bytes.len() - 1] != b'>' {
        return None;
    }
    let mut i = 1usize;
    let is_closing = bytes[i] == b'/';
    if is_closing {
        i += 1;
    }
    if i >= bytes.len() || !bytes[i].is_ascii_alphabetic() {
        return None;
    }
    let mut name_buf = [0u8; MAX_HTML_TAG_NAME_BYTES];
    let mut name_len = 0usize;
    let mut has_uppercase = false;
    while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'-') {
        if name_len >= MAX_HTML_TAG_NAME_BYTES {
            return None;
        }
        has_uppercase |= bytes[i].is_ascii_uppercase();
        name_buf[name_len] = bytes[i].to_ascii_lowercase();
        name_len += 1;
        i += 1;
    }
    if i >= bytes.len() || !matches!(bytes[i], b' ' | b'\t' | b'\r' | b'\n' | b'/' | b'>') {
        return None;
    }
    let name = std::str::from_utf8(&name_buf[..name_len]).ok()?;
    let known_idx = KNOWN_HTML_TAGS.binary_search(&name).ok()?;
    let attr_bytes = &bytes[i..bytes.len() - 1];
    let mut self_closing = false;
    let mut has_attrs = false;
    let mut quote: Option<u8> = None;
    let mut last_unquoted_non_ws: Option<usize> = None;
    for (idx, &b) in attr_bytes.iter().enumerate() {
        match quote {
            Some(q) => {
                if b == q {
                    quote = None;
                }
                last_unquoted_non_ws = Some(idx);
            }
            None => {
                if b == b'"' || b == b'\'' {
                    quote = Some(b);
                    last_unquoted_non_ws = Some(idx);
                } else if !matches!(b, b' ' | b'\t' | b'\r' | b'\n') {
                    last_unquoted_non_ws = Some(idx);
                }
            }
        }
    }
    let effective_end = if quote.is_none()
        && let Some(last_idx) = last_unquoted_non_ws
        && attr_bytes[last_idx] == b'/'
        && (last_idx == 0 || matches!(attr_bytes[last_idx - 1], b' ' | b'\t' | b'\r' | b'\n'))
    {
        self_closing = true;
        last_idx
    } else {
        attr_bytes.len()
    };
    if attr_bytes[..effective_end].iter().any(|b| !matches!(b, b' ' | b'\t' | b'\r' | b'\n')) {
        has_attrs = true;
    }

    Some(ParsedHtmlTag {
        known_idx: u8::try_from(known_idx).ok()?,
        is_closing,
        self_closing,
        has_uppercase,
        has_attrs,
        raw: trimmed,
    })
}

fn extract_html_attr<'a>(tag_raw: &'a str, target_name: &str) -> Option<&'a str> {
    let trimmed = tag_raw.trim();
    let bytes = trimmed.as_bytes();
    if bytes.len() < 3 || bytes[0] != b'<' || bytes[bytes.len() - 1] != b'>' {
        return None;
    }
    let body = &bytes[..bytes.len() - 1];
    let mut i = 1usize;
    if i < body.len() && body[i] == b'/' {
        return None;
    }
    while i < body.len() && (body[i].is_ascii_alphanumeric() || body[i] == b'-') {
        i += 1;
    }
    while i < body.len() {
        while i < body.len() && matches!(body[i], b' ' | b'\t' | b'\r' | b'\n' | b'/') {
            i += 1;
        }
        if i >= body.len() {
            break;
        }
        let name_start = i;
        while i < body.len() && !matches!(body[i], b'=' | b' ' | b'\t' | b'\r' | b'\n' | b'/' | b'>') {
            i += 1;
        }
        let attr_name = &trimmed[name_start..i];
        while i < body.len() && matches!(body[i], b' ' | b'\t' | b'\r' | b'\n') {
            i += 1;
        }
        if i < body.len() && body[i] == b'=' {
            i += 1;
            while i < body.len() && matches!(body[i], b' ' | b'\t' | b'\r' | b'\n') {
                i += 1;
            }
            if i >= body.len() {
                break;
            }
            let (val_start, val_end, next_i) = if matches!(body[i], b'"' | b'\'') {
                let quote = body[i];
                let vs = i + 1;
                let mut ve = vs;
                while ve < body.len() && body[ve] != quote {
                    ve += 1;
                }
                let ni = if ve < body.len() { ve + 1 } else { ve };
                (vs, ve, ni)
            } else {
                let vs = i;
                let mut ve = vs;
                while ve < body.len() && !matches!(body[ve], b' ' | b'\t' | b'\r' | b'\n') {
                    ve += 1;
                }
                (vs, ve, ve)
            };
            i = next_i;
            if attr_name.eq_ignore_ascii_case(target_name) {
                return Some(&trimmed[val_start..val_end]);
            }
        }
    }
    None
}

fn has_img_payload(tag_raw: &str) -> bool {
    extract_html_attr(tag_raw, "src").is_some_and(|s| !trim_ascii_horiz(s).is_empty())
        || extract_html_attr(tag_raw, "alt").is_some_and(|s| !trim_ascii_horiz(s).is_empty())
}

fn emit_html_image(dst: &mut String, tag_raw: &str, inside_link_label: bool) {
    let alt = extract_html_attr(tag_raw, "alt").map_or("", trim_ascii_horiz);
    let safe_src = match extract_html_attr(tag_raw, "src").map_or(ClassifiedHtmlUrl::UnsafeOrEmpty, classify_html_url) {
        ClassifiedHtmlUrl::ExternalHttp(u) | ClassifiedHtmlUrl::SafeOther(u) => u,
        ClassifiedHtmlUrl::UnsafeOrEmpty => "",
    };
    format_degraded_image(dst, alt, safe_src, inside_link_label);
}

#[inline]
fn classify_standalone_html_tag(tag: &ParsedHtmlTag<'_>) -> Option<InlineHtmlAction> {
    if tag.is_closing || !tag.is_void() {
        return None;
    }
    match tag.name() {
        "br" => Some(InlineHtmlAction::LineBreak),
        "hr" => Some(InlineHtmlAction::Rule),
        "img" if has_img_payload(tag.raw) => Some(InlineHtmlAction::Image),
        _ => None,
    }
}

fn classify_standalone_or_open_inline_html(input: &str, raw: &str, start: usize) -> Option<(InlineHtmlAction, bool)> {
    let trimmed = raw.trim();
    if trimmed.starts_with("<!--") && trimmed.ends_with("-->") {
        return Some((InlineHtmlAction::Strip, false));
    }
    let parsed = parse_html_tag(raw)?;
    if parsed.is_void() {
        return classify_standalone_html_tag(&parsed).map(|act| (act, false));
    }
    if parsed.is_closing || parsed.self_closing || is_likely_generic_open(&parsed, input, start) {
        return None;
    }
    Some((InlineHtmlAction::Preserve, true))
}

struct PairCandidate {
    token_idx: usize,
    known_idx: u8,
    is_closing: bool,
    is_pairable_open: bool,
}

/// Matches non-void open/close HTML tags in strictly O(m) amortized time using per-tag open
/// counts so adversarial streams with thousands of unmatched closers cannot trigger O(m^2) stack
/// scans. Returns `(matched_close_for, matched_open_for)` indexed parallel to `candidates`.
fn match_html_tag_pairs(candidates: &[PairCandidate]) -> (Vec<Option<usize>>, Vec<Option<usize>>) {
    let mut matched_close_for = vec![None; candidates.len()];
    let mut matched_open_for = vec![None; candidates.len()];
    let mut open_stack: Vec<(usize, u8)> = Vec::new();
    let mut open_counts = [0u32; KNOWN_HTML_TAGS.len()];

    for (cand_idx, cand) in candidates.iter().enumerate() {
        let count_slot = &mut open_counts[usize::from(cand.known_idx)];
        if !cand.is_closing {
            if cand.is_pairable_open {
                open_stack.push((cand_idx, cand.known_idx));
                *count_slot = count_slot.saturating_add(1);
            }
            continue;
        }
        if *count_slot == 0 {
            continue;
        }
        if let Some(stack_pos) = open_stack.iter().rposition(|&(_, open_k)| open_k == cand.known_idx) {
            let (open_cand_idx, _) = open_stack[stack_pos];
            matched_close_for[open_cand_idx] = Some(cand_idx);
            matched_open_for[cand_idx] = Some(open_cand_idx);
            for &(_, popped_k) in &open_stack[stack_pos..] {
                let slot = &mut open_counts[usize::from(popped_k)];
                *slot = slot.saturating_sub(1);
            }
            open_stack.truncate(stack_pos);
        }
    }
    (matched_close_for, matched_open_for)
}

fn is_inline_chunk_event(ev: &Event<'_>) -> bool {
    match ev {
        Event::Text(_)
        | Event::Code(_)
        | Event::InlineHtml(_)
        | Event::Html(_)
        | Event::SoftBreak
        | Event::HardBreak
        | Event::FootnoteReference(_)
        | Event::TaskListMarker(_)
        | Event::InlineMath(_)
        | Event::DisplayMath(_) => true,
        Event::Start(tag) => matches!(
            tag,
            Tag::Strong
                | Tag::Emphasis
                | Tag::Strikethrough
                | Tag::Superscript
                | Tag::Subscript
                | Tag::Link { .. }
                | Tag::Image { .. }
        ),
        Event::End(end) => matches!(
            end,
            TagEnd::Strong
                | TagEnd::Emphasis
                | TagEnd::Strikethrough
                | TagEnd::Superscript
                | TagEnd::Subscript
                | TagEnd::Link
                | TagEnd::Image
        ),
        _ => false,
    }
}

fn collect_top_level_inline_chunk<'a, I>(
    iter: &mut I,
    chunk: &mut Vec<(Event<'a>, Range<usize>)>,
) -> Option<(Event<'a>, Range<usize>)>
where
    I: Iterator<Item = (Event<'a>, Range<usize>)>,
{
    for (ev, range) in iter {
        if is_inline_chunk_event(&ev) {
            chunk.push((ev, range));
        } else {
            return Some((ev, range));
        }
    }
    None
}

fn format_paired_anchor_actions(
    tag_raw: &str,
    label_is_empty: bool,
    inside_link_label: bool,
) -> (InlineHtmlAction, InlineHtmlAction) {
    let classified = extract_html_attr(tag_raw, "href").map_or(ClassifiedHtmlUrl::UnsafeOrEmpty, classify_html_url);
    match classified {
        ClassifiedHtmlUrl::ExternalHttp(u) => {
            if label_is_empty {
                (InlineHtmlAction::Emit(u.to_string()), InlineHtmlAction::Strip)
            } else if inside_link_label {
                (InlineHtmlAction::Strip, InlineHtmlAction::Emit(format!(" ({u})")))
            } else {
                (InlineHtmlAction::Emit("[".to_string()), InlineHtmlAction::Emit(format!("]({u})")))
            }
        }
        ClassifiedHtmlUrl::SafeOther(u) => {
            if label_is_empty {
                (InlineHtmlAction::Emit(u.to_string()), InlineHtmlAction::Strip)
            } else {
                (InlineHtmlAction::Strip, InlineHtmlAction::Emit(format!(" ({u})")))
            }
        }
        ClassifiedHtmlUrl::UnsafeOrEmpty => (InlineHtmlAction::Strip, InlineHtmlAction::Strip),
    }
}

fn resolve_inline_html_actions<'a>(
    input: &str,
    chunk: &[(Event<'a>, Range<usize>)],
    initial_inside_link: bool,
) -> Vec<InlineHtmlAction> {
    let mut actions = vec![InlineHtmlAction::Preserve; chunk.len()];
    let mut link_depths = vec![initial_inside_link; chunk.len()];
    let mut link_depth = usize::from(initial_inside_link);
    let mut candidates: Vec<PairCandidate> = Vec::new();
    let mut is_comment = vec![false; chunk.len()];

    for (idx, (ev, range)) in chunk.iter().enumerate() {
        link_depths[idx] = link_depth > 0;
        match ev {
            Event::Start(Tag::Link { link_type, .. }) if *link_type != LinkType::Email => {
                link_depth += 1;
            }
            Event::End(TagEnd::Link) => {
                link_depth = link_depth.saturating_sub(1);
            }
            Event::InlineHtml(raw) => {
                let trimmed = raw.trim();
                if trimmed.starts_with("<!--") && trimmed.ends_with("-->") {
                    is_comment[idx] = true;
                    continue;
                }
                if let Some(parsed) = parse_html_tag(raw) {
                    if parsed.is_void() {
                        if let Some(act) = classify_standalone_html_tag(&parsed) {
                            actions[idx] = act;
                        }
                    } else {
                        let is_pairable_open = !parsed.is_closing
                            && !parsed.self_closing
                            && !is_likely_generic_open(&parsed, input, range.start);
                        candidates.push(PairCandidate {
                            token_idx: idx,
                            known_idx: parsed.known_idx,
                            is_closing: parsed.is_closing,
                            is_pairable_open,
                        });
                    }
                }
            }
            _ => {}
        }
    }

    for (idx, flag) in is_comment.iter().enumerate() {
        if *flag {
            actions[idx] = InlineHtmlAction::Strip;
        }
    }

    let (matched_close_for, _) = match_html_tag_pairs(&candidates);
    let mut defer_links: Vec<(usize, usize)> = Vec::new();

    for (cand_idx, cand) in candidates.iter().enumerate() {
        let Some(close_cand_idx) = matched_close_for[cand_idx] else {
            continue;
        };
        let open_chunk_idx = cand.token_idx;
        let close_chunk_idx = candidates[close_cand_idx].token_idx;
        let name = KNOWN_HTML_TAGS[usize::from(cand.known_idx)];
        match name {
            "a" => defer_links.push((open_chunk_idx, close_chunk_idx)),
            "abbr" => {
                actions[open_chunk_idx] = InlineHtmlAction::Strip;
                let title = match &chunk[open_chunk_idx].0 {
                    Event::InlineHtml(raw) => extract_html_attr(raw, "title").map_or("", trim_ascii_horiz),
                    _ => "",
                };
                if title.is_empty() {
                    actions[close_chunk_idx] = InlineHtmlAction::Strip;
                } else {
                    actions[close_chunk_idx] = InlineHtmlAction::Emit(format!(" ({title})"));
                }
            }
            _ => {
                actions[open_chunk_idx] = InlineHtmlAction::Strip;
                actions[close_chunk_idx] = InlineHtmlAction::Strip;
            }
        }
    }

    for (open_chunk_idx, close_chunk_idx) in defer_links {
        let has_label = chunk[open_chunk_idx + 1..close_chunk_idx].iter().enumerate().any(|(rel, (ev, _))| {
            let ci = open_chunk_idx + 1 + rel;
            match ev {
                Event::Text(t) | Event::Code(t) => !trim_ascii_horiz(t).is_empty(),
                Event::Start(Tag::Image { .. }) | Event::FootnoteReference(_) | Event::TaskListMarker(_) => true,
                Event::InlineHtml(_) => !matches!(actions[ci], InlineHtmlAction::Strip | InlineHtmlAction::LineBreak),
                _ => false,
            }
        });
        let raw = match &chunk[open_chunk_idx].0 {
            Event::InlineHtml(r) => r.as_ref(),
            _ => "",
        };
        let (open_act, close_act) = format_paired_anchor_actions(raw, !has_label, link_depths[open_chunk_idx]);
        actions[open_chunk_idx] = open_act;
        actions[close_chunk_idx] = close_act;
    }

    actions
}

fn lookup_resolved_inline_action(resolved: &[(usize, InlineHtmlAction)], range_start: usize) -> InlineHtmlAction {
    resolved
        .binary_search_by_key(&range_start, |(pos, _)| *pos)
        .map_or(InlineHtmlAction::Preserve, |idx| resolved[idx].1.clone())
}

#[allow(clippy::too_many_arguments)]
fn apply_top_level_inline_html(
    raw: &str,
    range: Range<usize>,
    act: InlineHtmlAction,
    out: &mut Option<String>,
    input: &str,
    cursor: &mut usize,
    containers: ContainerDepth,
    stats: &mut AdaptStats,
    prefix_scratch: &mut String,
    trailing_removed: &mut bool,
    inside_link_label: bool,
) {
    match act {
        InlineHtmlAction::Preserve => {
            *trailing_removed = false;
        }
        InlineHtmlAction::Strip => {
            stats.html_nodes += 1;
            let _ = ensure_out(out, input, cursor, range.start);
            *cursor = range.end;
        }
        InlineHtmlAction::LineBreak => {
            stats.html_nodes += 1;
            *trailing_removed = false;
            if containers.has_prefix() {
                let prefix = build_continuation_prefix(input, range.start, containers, prefix_scratch);
                let buf = ensure_out(out, input, cursor, range.start);
                buf.push('\n');
                buf.push_str(prefix);
            } else {
                let buf = ensure_out(out, input, cursor, range.start);
                buf.push('\n');
            }
            *cursor = range.end;
        }
        InlineHtmlAction::Rule => {
            stats.html_nodes += 1;
            *trailing_removed = false;
            let buf = ensure_out(out, input, cursor, range.start);
            buf.push_str("---");
            *cursor = range.end;
        }
        InlineHtmlAction::Image => {
            stats.html_nodes += 1;
            *trailing_removed = false;
            let buf = ensure_out(out, input, cursor, range.start);
            emit_html_image(buf, raw, inside_link_label);
            *cursor = range.end;
        }
        InlineHtmlAction::Emit(text) => {
            stats.html_nodes += 1;
            if !text.is_empty() {
                *trailing_removed = false;
            }
            let buf = ensure_out(out, input, cursor, range.start);
            buf.push_str(&text);
            *cursor = range.end;
        }
    }
}

fn apply_inline_html_to_string(
    raw: &str,
    act: InlineHtmlAction,
    dst: &mut String,
    stats: &mut AdaptStats,
    inside_link_label: bool,
) {
    match act {
        InlineHtmlAction::Preserve => dst.push_str(raw),
        InlineHtmlAction::Strip => stats.html_nodes += 1,
        InlineHtmlAction::LineBreak => {
            stats.html_nodes += 1;
            if !dst.ends_with([' ', '\t']) {
                dst.push(' ');
            }
        }
        InlineHtmlAction::Rule => {
            stats.html_nodes += 1;
            dst.push_str("---");
        }
        InlineHtmlAction::Image => {
            stats.html_nodes += 1;
            emit_html_image(dst, raw, inside_link_label);
        }
        InlineHtmlAction::Emit(text) => {
            stats.html_nodes += 1;
            dst.push_str(&text);
        }
    }
}

fn rewrite_email_autolink<'a, I>(
    range: Range<usize>,
    dest_url: &str,
    iter: &mut I,
    out: &mut Option<String>,
    input: &str,
    cursor: &mut usize,
    stats: &mut AdaptStats,
) where
    I: Iterator<Item = (Event<'a>, Range<usize>)>,
{
    stats.email_autolinks += 1;
    skip_nested_tag(iter, TagEnd::Link);
    let buf = ensure_out(out, input, cursor, range.start);
    buf.push_str(dest_url);
    *cursor = range.end;
}

#[allow(clippy::too_many_arguments)]
fn rewrite_image<'a, I>(
    range: Range<usize>,
    dest_url: &str,
    iter: &mut I,
    out: &mut Option<String>,
    input: &str,
    cursor: &mut usize,
    stats: &mut AdaptStats,
    scratch: &mut String,
    inside_link_label: bool,
) where
    I: Iterator<Item = (Event<'a>, Range<usize>)>,
{
    stats.images += 1;
    scratch.clear();
    collect_image_alt(iter, scratch);
    let buf = ensure_out(out, input, cursor, range.start);
    format_degraded_image(buf, trim_ascii_horiz(scratch), dest_url, inside_link_label);
    *cursor = range.end;
}

#[allow(clippy::too_many_arguments)]
fn handle_top_level_non_html_inline_event<'a, I>(
    event: Event<'a>,
    range: Range<usize>,
    chunk_iter: &mut I,
    input: &str,
    out: &mut Option<String>,
    cursor: &mut usize,
    stats: &mut AdaptStats,
    scratch: &mut String,
    in_link_depth: &mut usize,
    trailing_removed: &mut bool,
) where
    I: Iterator<Item = (usize, (Event<'a>, Range<usize>))>,
{
    match event {
        Event::TaskListMarker(checked) => {
            *trailing_removed = false;
            stats.task_items += 1;
            let buf = ensure_out(out, input, cursor, range.start);
            buf.push_str(if checked { TASK_CHECKED_MARKER } else { TASK_UNCHECKED_MARKER });
            *cursor = range.end;
        }
        Event::FootnoteReference(label) => {
            *trailing_removed = false;
            stats.footnotes += 1;
            let buf = ensure_out(out, input, cursor, range.start);
            buf.push('[');
            buf.push_str(&label);
            buf.push(']');
            *cursor = range.end;
        }
        Event::Start(Tag::Link { link_type: LinkType::Email, dest_url, .. }) => {
            *trailing_removed = false;
            let mut stripped_iter = chunk_iter.map(|(_, pair)| pair);
            rewrite_email_autolink(range, &dest_url, &mut stripped_iter, out, input, cursor, stats);
        }
        Event::Start(Tag::Link { .. }) => {
            *in_link_depth += 1;
            *trailing_removed = false;
        }
        Event::End(TagEnd::Link) => {
            *in_link_depth = in_link_depth.saturating_sub(1);
        }
        Event::Start(Tag::Image { dest_url, .. }) => {
            *trailing_removed = false;
            let inside = *in_link_depth > 0;
            let mut stripped_iter = chunk_iter.map(|(_, pair)| pair);
            rewrite_image(range, &dest_url, &mut stripped_iter, out, input, cursor, stats, scratch, inside);
        }
        Event::Text(_) | Event::Code(_) | Event::SoftBreak | Event::HardBreak => {
            *trailing_removed = false;
        }
        _ => {}
    }
}

#[derive(Clone, Copy)]
enum TagEndSearch {
    Closed(usize),
    Unclosed,
    RestartAt(usize),
}

fn find_html_tag_end_monotonic(bytes: &[u8], lt_idx: usize) -> TagEndSearch {
    let mut i = lt_idx + 1;
    let mut quote: Option<u8> = None;
    while i < bytes.len() {
        let b = bytes[i];
        match quote {
            Some(q) => {
                if b == q {
                    quote = None;
                }
            }
            None => {
                if b == b'"' || b == b'\'' {
                    quote = Some(b);
                } else if b == b'<' {
                    return TagEndSearch::RestartAt(i);
                } else if b == b'>' {
                    return TagEndSearch::Closed(i + 1);
                }
            }
        }
        i += 1;
    }
    TagEndSearch::Unclosed
}

struct HtmlBlockToken {
    start: usize,
    end: usize,
    kind: HtmlBlockTokenKind,
}

enum HtmlBlockTokenKind {
    Comment,
    Tag { known_idx: u8, is_closing: bool, is_void: bool, is_pairable_open: bool },
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum HtmlBlockSep {
    Space,
    Newline,
}

#[derive(Clone)]
enum BlockHtmlAction {
    Preserve,
    Strip,
    StripBlockSep(HtmlBlockSep),
    LineBreak,
    Rule,
    Image,
    Emit { text: String, sep_eligible: bool },
}

fn token_is_block_cell_sep(known_idx: u8, is_closing: bool) -> Option<HtmlBlockSep> {
    let name = KNOWN_HTML_TAGS[usize::from(known_idx)];
    if BLOCK_SEP_HTML_TAGS.binary_search(&name).is_ok() {
        Some(HtmlBlockSep::Newline)
    } else if is_closing && matches!(name, "td" | "th") {
        Some(HtmlBlockSep::Space)
    } else {
        None
    }
}

fn inline_to_block_action(act: InlineHtmlAction) -> BlockHtmlAction {
    match act {
        InlineHtmlAction::Preserve => BlockHtmlAction::Preserve,
        InlineHtmlAction::Strip => BlockHtmlAction::Strip,
        InlineHtmlAction::LineBreak => BlockHtmlAction::LineBreak,
        InlineHtmlAction::Rule => BlockHtmlAction::Rule,
        InlineHtmlAction::Image => BlockHtmlAction::Image,
        InlineHtmlAction::Emit(text) => BlockHtmlAction::Emit { text, sep_eligible: true },
    }
}

/// Processes a CommonMark HTML block in O(n) single pass with zero regexes and strict zero
/// backtracking on unclosed `<`, quotes, or unclosed `<!--` comments.
///
/// Returns:
/// - `None`: no actionable HTML tags or closed comments appeared (fast path preserved untouched).
/// - `Some(true)`: block rewritten with non-empty visible output.
/// - `Some(false)`: block rewritten to empty output and removed cleanly.
#[allow(clippy::too_many_arguments)]
fn rewrite_html_block<'a, I>(
    input: &str,
    range: Range<usize>,
    iter: &mut I,
    out: &mut Option<String>,
    cursor: &mut usize,
    containers: ContainerDepth,
    stats: &mut AdaptStats,
    scratch: &mut String,
    prefix_scratch: &mut String,
    tokens: &mut Vec<HtmlBlockToken>,
    actions: &mut Vec<BlockHtmlAction>,
) -> Option<bool>
where
    I: Iterator<Item = (Event<'a>, Range<usize>)>,
{
    scratch.clear();
    for (ev, _) in iter {
        match ev {
            Event::End(TagEnd::HtmlBlock) => break,
            Event::Html(chunk) => scratch.push_str(&chunk),
            _ => {}
        }
    }

    tokens.clear();
    let raw_bytes = scratch.as_bytes();
    let mut i = 0usize;
    let mut no_more_comment_close = false;
    while i < raw_bytes.len() {
        if raw_bytes[i..].starts_with(b"<!--") {
            if !no_more_comment_close && let Some(rel) = raw_bytes[i + 4..].windows(3).position(|w| w == b"-->") {
                let end = i + 4 + rel + 3;
                tokens.push(HtmlBlockToken { start: i, end, kind: HtmlBlockTokenKind::Comment });
                i = end;
            } else {
                // Unclosed `<!--`: stop searching for `-->` so trailing body text is preserved
                // untouched and repeated `<!--` cannot trigger quadratic rescans.
                no_more_comment_close = true;
                i += 4;
            }
        } else if raw_bytes[i] == b'<' {
            match find_html_tag_end_monotonic(raw_bytes, i) {
                TagEndSearch::Closed(end) => {
                    if let Some(parsed) = parse_html_tag(&scratch[i..end]) {
                        let is_void = parsed.is_void();
                        let is_pairable_open = !is_void
                            && !parsed.is_closing
                            && !parsed.self_closing
                            && !is_likely_generic_open(&parsed, scratch, i);
                        tokens.push(HtmlBlockToken {
                            start: i,
                            end,
                            kind: HtmlBlockTokenKind::Tag {
                                known_idx: parsed.known_idx,
                                is_closing: parsed.is_closing,
                                is_void,
                                is_pairable_open,
                            },
                        });
                    }
                    i = end;
                }
                TagEndSearch::RestartAt(next_lt) => {
                    i = next_lt;
                }
                TagEndSearch::Unclosed => {
                    break;
                }
            }
        } else {
            i += 1;
        }
    }

    if tokens.is_empty() {
        return None;
    }

    actions.clear();
    actions.resize(tokens.len(), BlockHtmlAction::Preserve);
    let mut candidates: Vec<PairCandidate> = Vec::new();

    for (tok_idx, tok) in tokens.iter().enumerate() {
        match tok.kind {
            HtmlBlockTokenKind::Comment => {
                actions[tok_idx] = BlockHtmlAction::Strip;
            }
            HtmlBlockTokenKind::Tag { known_idx, is_closing, is_void, is_pairable_open } => {
                if is_void {
                    if !is_closing {
                        let name = KNOWN_HTML_TAGS[usize::from(known_idx)];
                        match name {
                            "br" => actions[tok_idx] = BlockHtmlAction::LineBreak,
                            "hr" => actions[tok_idx] = BlockHtmlAction::Rule,
                            "img" if has_img_payload(&scratch[tok.start..tok.end]) => {
                                actions[tok_idx] = BlockHtmlAction::Image;
                            }
                            _ => {}
                        }
                    }
                } else {
                    candidates.push(PairCandidate { token_idx: tok_idx, known_idx, is_closing, is_pairable_open });
                }
            }
        }
    }

    let (matched_close_for, _) = match_html_tag_pairs(&candidates);
    let mut defer_links: Vec<(usize, usize)> = Vec::new();

    for (cand_idx, cand) in candidates.iter().enumerate() {
        let Some(close_cand_idx) = matched_close_for[cand_idx] else {
            continue;
        };
        let open_tok_idx = cand.token_idx;
        let close_tok_idx = candidates[close_cand_idx].token_idx;
        let name = KNOWN_HTML_TAGS[usize::from(cand.known_idx)];
        match name {
            "a" => defer_links.push((open_tok_idx, close_tok_idx)),
            "abbr" => {
                actions[open_tok_idx] = BlockHtmlAction::Strip;
                let title = extract_html_attr(&scratch[tokens[open_tok_idx].start..tokens[open_tok_idx].end], "title")
                    .map_or("", trim_ascii_horiz);
                if title.is_empty() {
                    actions[close_tok_idx] = BlockHtmlAction::Strip;
                } else {
                    actions[close_tok_idx] = BlockHtmlAction::Emit { text: format!(" ({title})"), sep_eligible: false };
                }
            }
            _ => {
                actions[open_tok_idx] = token_is_block_cell_sep(cand.known_idx, false)
                    .map_or(BlockHtmlAction::Strip, BlockHtmlAction::StripBlockSep);
                actions[close_tok_idx] = token_is_block_cell_sep(cand.known_idx, true)
                    .map_or(BlockHtmlAction::Strip, BlockHtmlAction::StripBlockSep);
            }
        }
    }

    let mut empty_anchor_close: Vec<(usize, usize)> = Vec::new();
    for (open_tok_idx, close_tok_idx) in defer_links {
        let mut cursor_pos = tokens[open_tok_idx].end;
        let close_start = tokens[close_tok_idx].start;
        let mut has_label = false;
        for (inner_tok_idx, tok) in tokens.iter().enumerate().take(close_tok_idx).skip(open_tok_idx + 1) {
            if tok.start > cursor_pos && !trim_ascii_horiz(&scratch[cursor_pos..tok.start]).is_empty() {
                has_label = true;
                break;
            }
            if !matches!(
                actions[inner_tok_idx],
                BlockHtmlAction::Strip | BlockHtmlAction::StripBlockSep(_) | BlockHtmlAction::LineBreak
            ) {
                has_label = true;
                break;
            }
            cursor_pos = tok.end;
        }
        if !has_label && cursor_pos < close_start && !trim_ascii_horiz(&scratch[cursor_pos..close_start]).is_empty() {
            has_label = true;
        }
        let raw_open = &scratch[tokens[open_tok_idx].start..tokens[open_tok_idx].end];
        let (open_act, close_act) = format_paired_anchor_actions(raw_open, !has_label, false);
        actions[open_tok_idx] = inline_to_block_action(open_act);
        actions[close_tok_idx] = inline_to_block_action(close_act);
        if !has_label {
            empty_anchor_close.push((open_tok_idx, close_tok_idx));
        }
    }

    if actions.iter().all(|a| matches!(a, BlockHtmlAction::Preserve)) {
        return None;
    }

    stats.html_nodes += 1;

    let buf_len_before = out.as_ref().map_or(0, String::len);
    let _ = ensure_out(out, input, cursor, range.start);
    let cont_prefix = build_continuation_prefix(input, range.start, containers, prefix_scratch);
    let buf = out.as_mut().expect("output initialized");
    let block_out_start = buf.len();

    let body = scratch.as_str();
    let body_end = body.strip_suffix('\n').unwrap_or(body).len();

    let mut line_out_start = buf.len();
    let mut content_start = buf.len();
    let mut emitted_lines = 0usize;
    let mut line_touched_by_action = false;
    let mut emitted_any_visible = false;
    let mut pending_sep: Option<HtmlBlockSep> = None;

    let flush_sep_before_visible = |buf: &mut String,
                                    pending_sep: &mut Option<HtmlBlockSep>,
                                    content_start: &mut usize,
                                    line_out_start: &mut usize,
                                    emitted_lines: &mut usize| {
        let Some(sep) = pending_sep.take() else {
            return;
        };
        match sep {
            HtmlBlockSep::Newline => {
                while buf.len() > *content_start && matches!(buf.as_bytes().last(), Some(b' ' | b'\t')) {
                    buf.pop();
                }
                *emitted_lines += 1;
                *line_out_start = buf.len();
                buf.push('\n');
                buf.push_str(cont_prefix);
                *content_start = buf.len();
            }
            HtmlBlockSep::Space => {
                if !buf.ends_with([' ', '\t', '\n']) {
                    buf.push(' ');
                }
            }
        }
    };

    let push_gap = |gap: &str,
                    buf: &mut String,
                    line_out_start: &mut usize,
                    content_start: &mut usize,
                    emitted_lines: &mut usize,
                    line_touched_by_action: &mut bool,
                    emitted_any_visible: &mut bool,
                    pending_sep: &mut Option<HtmlBlockSep>| {
        for (seg_idx, seg) in gap.split('\n').enumerate() {
            if seg_idx > 0 {
                if *line_touched_by_action && buf[*content_start..].bytes().all(|b| b == b' ' || b == b'\t') {
                    buf.truncate(*line_out_start);
                } else {
                    *emitted_lines += 1;
                }
                *line_out_start = buf.len();
                if *emitted_lines > 0 {
                    buf.push('\n');
                    buf.push_str(cont_prefix);
                    *pending_sep = None;
                }
                *content_start = buf.len();
                *line_touched_by_action = false;
            }
            if seg.is_empty() {
                continue;
            }
            let has_visible = seg.bytes().any(|b| !matches!(b, b' ' | b'\t'));
            if pending_sep.is_some() {
                if !has_visible {
                    continue;
                }
                flush_sep_before_visible(buf, pending_sep, content_start, line_out_start, emitted_lines);
                let trimmed_seg = seg.trim_start_matches([' ', '\t']);
                buf.push_str(trimmed_seg);
                *emitted_any_visible = true;
            } else {
                buf.push_str(seg);
                if has_visible {
                    *emitted_any_visible = true;
                }
            }
        }
    };

    let mut pos = 0usize;
    let mut skip_ws_until_tok: Option<usize> = None;

    for (tok_idx, tok) in tokens.iter().enumerate() {
        if tok.start >= body_end {
            break;
        }
        let gap_end = tok.start.min(body_end);
        if gap_end > pos {
            let gap = &body[pos..gap_end];
            if skip_ws_until_tok.is_none() || gap.bytes().any(|b| !matches!(b, b' ' | b'\t' | b'\r' | b'\n')) {
                push_gap(
                    gap,
                    buf,
                    &mut line_out_start,
                    &mut content_start,
                    &mut emitted_lines,
                    &mut line_touched_by_action,
                    &mut emitted_any_visible,
                    &mut pending_sep,
                );
            }
        }

        if skip_ws_until_tok == Some(tok_idx) {
            skip_ws_until_tok = None;
        }

        let tok_end = tok.end.min(body_end);
        match &actions[tok_idx] {
            BlockHtmlAction::Preserve => {
                let raw_tok = &body[tok.start..tok_end];
                push_gap(
                    raw_tok,
                    buf,
                    &mut line_out_start,
                    &mut content_start,
                    &mut emitted_lines,
                    &mut line_touched_by_action,
                    &mut emitted_any_visible,
                    &mut pending_sep,
                );
            }
            BlockHtmlAction::Strip => {
                line_touched_by_action = true;
            }
            BlockHtmlAction::StripBlockSep(sep) => {
                line_touched_by_action = true;
                if emitted_any_visible {
                    pending_sep = Some(pending_sep.map_or(*sep, |cur| cur.max(*sep)));
                }
            }
            BlockHtmlAction::LineBreak => {
                pending_sep = None;
                buf.push('\n');
                buf.push_str(cont_prefix);
                line_touched_by_action = true;
                emitted_any_visible = true;
            }
            BlockHtmlAction::Rule => {
                flush_sep_before_visible(
                    buf,
                    &mut pending_sep,
                    &mut content_start,
                    &mut line_out_start,
                    &mut emitted_lines,
                );
                buf.push_str("---");
                line_touched_by_action = true;
                emitted_any_visible = true;
            }
            BlockHtmlAction::Image => {
                flush_sep_before_visible(
                    buf,
                    &mut pending_sep,
                    &mut content_start,
                    &mut line_out_start,
                    &mut emitted_lines,
                );
                emit_html_image(buf, &scratch[tok.start..tok.end], false);
                line_touched_by_action = true;
                emitted_any_visible = true;
            }
            BlockHtmlAction::Emit { text, sep_eligible } => {
                if *sep_eligible {
                    flush_sep_before_visible(
                        buf,
                        &mut pending_sep,
                        &mut content_start,
                        &mut line_out_start,
                        &mut emitted_lines,
                    );
                }
                buf.push_str(text);
                line_touched_by_action = true;
                if !text.is_empty() {
                    emitted_any_visible = true;
                }
                if let Some(&(_, close_tok)) = empty_anchor_close.iter().find(|&&(o, _)| o == tok_idx) {
                    skip_ws_until_tok = Some(close_tok);
                }
            }
        }
        pos = tok_end;
    }

    if pos < body_end {
        push_gap(
            &body[pos..body_end],
            buf,
            &mut line_out_start,
            &mut content_start,
            &mut emitted_lines,
            &mut line_touched_by_action,
            &mut emitted_any_visible,
            &mut pending_sep,
        );
    }

    if line_touched_by_action && buf[content_start..].bytes().all(|b| b == b' ' || b == b'\t') {
        buf.truncate(line_out_start);
    }

    let range_end = range.end;
    if buf.len() == block_out_start
        || buf[block_out_start..].bytes().all(|b| matches!(b, b' ' | b'\t' | b'\r' | b'\n' | b'>'))
    {
        buf.truncate(block_out_start);
        finalize_empty_block_removal(input, range_end, buf, buf_len_before, cursor, containers);
        return Some(false);
    }

    buf.push_str(trailing_eol(&input[range]));
    *cursor = range_end;
    Some(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_borrowed(input: &str) {
        let (out, stats) = adapt_post_markdown_with_stats(input);
        match out {
            Cow::Borrowed(s) => {
                assert!(std::ptr::eq(s, input), "expected zero-copy Cow::Borrowed pointing to input slice")
            }
            Cow::Owned(owned) => panic!("expected fast-path Cow::Borrowed, got Owned({owned:?}) for {input:?}"),
        }
        assert!(!stats.any(), "expected zero AdaptStats on fast path for {input:?}, got {stats:?}");
    }

    #[test]
    fn known_html_tags_list_is_strictly_sorted_ascii_lowercase_and_unique() {
        for list in [KNOWN_HTML_TAGS, VOID_HTML_TAGS, BLOCK_SEP_HTML_TAGS] {
            for pair in list.windows(2) {
                assert!(pair[0] < pair[1], "HTML tag list out of order or duplicate: {:?} >= {:?}", pair[0], pair[1]);
            }
            for tag in list {
                assert!(!tag.is_empty());
                assert!(tag.len() <= MAX_HTML_TAG_NAME_BYTES);
                assert!(tag.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-'));
                assert!(KNOWN_HTML_TAGS.binary_search(tag).is_ok(), "tag {tag:?} missing from KNOWN_HTML_TAGS");
            }
        }
    }

    #[test]
    fn fast_path_returns_borrowed_without_allocation_for_supported_markdown() {
        assert_borrowed("");
        assert_borrowed("普通中文回复，包含全角标点：，。！？；【】（）以及 @Alice");
        assert_borrowed("**加粗**、*斜体*、~~删除线~~、`inline_code`、[文档链接](https://example.com/doc)");
        assert_borrowed("1. 第一步\n2. 第二步\n\n- 无序 A\n- 无序 B\n\n> 引用段落\n\n---");
        assert_borrowed("行内代码中的管道与井号：`a | b`、`# not a heading`、`- [ ] not task`");
        assert_borrowed(
            "```markdown\n# 围栏代码块中的标题\n| 列1 | 列2 |\n|---|---|\n| a | b |\n- [ ] task\n<div>raw</div>\n[^1]\n```\n",
        );
        assert_borrowed("~~~\n## tilde fence heading\n| A | B |\n|---|---|\n| 1 | 2 |\n~~~\n");
        assert_borrowed("````markdown\n```rust\n# inside 4-backtick fence\n| a | b |\n```\n````\n");
        assert_borrowed("转义管道 a \\| b 与标签 #hashtag 紧贴无空格");
        assert_borrowed("泛型写法 Vec<String>、Option<T> 与飞书扩展 <at user_id=\"ou_1\">Bob</at>");
        assert_borrowed("未定义脚注引用 [^missing] 原样保留");
    }

    #[test]
    fn compact_tables_up_to_four_columns_convert_to_inline_bullet_items() {
        let input = "\
| 服务 | 状态 | 延迟 | 负责人 |
|---|---|---|---|
| api-edge | **正常** | `12ms` | [Alice](https://example.com/u/alice) @Alice |
| worker-1 | 降级 | | Bob |
| | 备用 | 30ms | |";

        let (out, stats) = adapt_post_markdown_with_stats(input);
        assert_eq!(stats.tables, 1);
        assert_eq!(
            out.as_ref(),
            "\
- 服务：api-edge；状态：**正常**；延迟：`12ms`；负责人：[Alice](https://example.com/u/alice) @Alice
- 服务：worker-1；状态：降级；负责人：Bob
- 状态：备用；延迟：30ms"
        );

        let empty_header_col = "| | 值 |\n|---|---|\n| 备注 | ok |\n";
        assert_eq!(adapt_post_markdown(empty_header_col).as_ref(), "- 备注；值：ok\n");
    }

    #[test]
    fn four_vs_five_column_threshold_switches_compact_vs_paragraph_layout() {
        let four_cols = "| A | B | C | D |\n|---|---|---|---|\n| 1 | 2 | 3 | 4 |\n| 5 | 6 | 7 | 8 |\n";
        assert_eq!(adapt_post_markdown(four_cols).as_ref(), "- A：1；B：2；C：3；D：4\n- A：5；B：6；C：7；D：8\n");

        let five_cols = "| A | B | C | D | E |\n|---|---|---|---|---|\n| 1 | 2 | | 4 | 5 |\n| 6 | 7 | 8 | 9 | 10 |\n";
        assert_eq!(
            adapt_post_markdown(five_cols).as_ref(),
            "A：1\nB：2\nD：4\nE：5\n\nA：6\nB：7\nC：8\nD：9\nE：10\n"
        );
    }

    #[test]
    fn table_cells_preserve_escaped_pipes_entities_and_code_spans() {
        let input = "| 表达式 | 说明 | 链接 |\n|---|---|---|\n| `a\\|b` | x \\| y \\*lit\\* &lt;tag&gt; | [a \\| b](https://example.com \"t\") |\n";
        let out = adapt_post_markdown(input);
        assert_eq!(
            out.as_ref(),
            "- 表达式：`a|b`；说明：x | y \\*lit\\* &lt;tag&gt;；链接：[a | b](https://example.com \"t\")\n"
        );
    }

    #[test]
    fn empty_and_header_only_tables_are_elided_without_extra_blank_lines() {
        assert_eq!(adapt_post_markdown("| 列1 | 列2 |\n|---|---|\n").as_ref(), "列1；列2\n");
        assert_eq!(adapt_post_markdown("| 列1 | 列2 |\n|---|---|\n|   |   |\n").as_ref(), "列1；列2\n");
        assert_eq!(adapt_post_markdown("| 列1 | 列2 |\n|---|---|\n\n正文").as_ref(), "列1；列2\n\n正文");
        assert_eq!(adapt_post_markdown("|   |   |\n|---|---|\n").as_ref(), "");
        assert_eq!(adapt_post_markdown("前文\n\n|   |   |\n|---|---|\n\n后文").as_ref(), "前文\n\n后文");
        assert_eq!(adapt_post_markdown("前文\n\n|   |   |\n|---|---|\n").as_ref(), "前文\n");
        assert_eq!(adapt_post_markdown("前文\n\n|   |   |\n|---|---|").as_ref(), "前文");
    }

    #[test]
    fn atx_and_setext_headings_become_bold_lines_without_double_bold_nesting() {
        let input = "\
# 一级标题
## 二级标题 ##
###### 六级标题

一级 Setext
===

二级 Setext
---

## **已是粗体** 与普通文字
### ***粗斜体***
#### [**带链接粗体**](https://example.com/doc)
##### 转义 \\*星号\\* 与 @Alice
##   ";

        let (out, stats) = adapt_post_markdown_with_stats(input);
        assert_eq!(stats.headings, 10);
        assert_eq!(
            out.as_ref(),
            "\
**一级标题**
**二级标题**
**六级标题**

**一级 Setext**

**二级 Setext**

**已是粗体 与普通文字**
***粗斜体***
**[带链接粗体](https://example.com/doc)**
**转义 \\*星号\\* 与 @Alice**"
        );
    }

    #[test]
    fn task_lists_footnotes_html_indented_code_email_and_images_degrade_cleanly() {
        let input = "\
- [ ] 待办任务
- [x] 已完成
  1. [X] 嵌套已完成

参考文档[^1] 与代码说明。

[^1]: 第一行脚注
    **加粗脚注**

<div>
第一行 <br> 第二行 <span style=\"color:red\">警告</span> Vec<String>
</div>

<!-- 隐藏注释 -->

    fn demo() {
        let s = \"```\";
    }

联系 <ops@example.com> 或看图片 ![架构图](https://example.com/arch.png) 与 ![](https://example.com/raw.png) 与 ![本地](assets/a.png)";

        let (out, stats) = adapt_post_markdown_with_stats(input);
        assert_eq!(stats.task_items, 3);
        assert_eq!(stats.footnotes, 2);
        assert!(stats.html_nodes >= 2);
        assert_eq!(stats.indented_code_blocks, 1);
        assert_eq!(stats.email_autolinks, 1);
        assert_eq!(stats.images, 3);
        assert_eq!(
            out.as_ref(),
            "\
- ☐ 待办任务
- ☑ 已完成
  1. ☑ 嵌套已完成

参考文档[1] 与代码说明。

[1] 第一行脚注
    **加粗脚注**

第一行 
 第二行 警告 Vec<String>

````
fn demo() {
    let s = \"```\";
}
````

联系 ops@example.com 或看图片 [架构图](https://example.com/arch.png) 与 https://example.com/raw.png 与 本地 (assets/a.png)"
        );
    }

    #[test]
    fn html_attribute_greater_than_and_unicode_crlf_containers_work() {
        let html_attr = "<a title=\"a > b\" href=\"https://example.com\">点这里</a>";
        assert_eq!(adapt_post_markdown(html_attr).as_ref(), "[点这里](https://example.com)");

        let quoted = "> ## 引用标题\r\n>\r\n> | 列1 | 列2 |\r\n> |---|---|\r\n> | 🚀 | 👨‍👩‍👧‍👦 |\r\n";
        assert_eq!(adapt_post_markdown(quoted).as_ref(), "> **引用标题**\r\n>\r\n> - 列1：🚀；列2：👨‍👩‍👧‍👦\r\n");

        let quoted_wide = "> | C1 | C2 | C3 | C4 | C5 |\n> |---|---|---|---|---|\n> | 1 | 2 | 3 | 4 | 5 |\n> | 6 | 7 | 8 | 9 | 10 |\n";
        assert_eq!(
            adapt_post_markdown(quoted_wide).as_ref(),
            "> C1：1\n> C2：2\n> C3：3\n> C4：4\n> C5：5\n>\n> C1：6\n> C2：7\n> C3：8\n> C4：9\n> C5：10\n"
        );
    }

    #[test]
    fn heading_and_table_inside_footnote_definition_adapt_in_single_pass() {
        let input =
            "正文[^note]\n\n[^note]:\n    ## 脚注标题\n\n    | A | B |\n    |---|---|\n    | 1 | 2 |\n    | 3 | 4 |\n";
        assert_eq!(
            adapt_post_markdown(input).as_ref(),
            "正文[note]\n\n[note] **脚注标题**\n\n    - A：1；B：2\n    - A：3；B：4\n"
        );
    }

    #[test]
    fn nested_containers_multiline_setext_and_heading_escaped_pipe_work() {
        let list_table = "- 外层项\n  | A | B |\n  |---|---|\n  | 1 | 2 |\n  | 3 | 4 |\n";
        assert_eq!(adapt_post_markdown(list_table).as_ref(), "- 外层项\n  - A：1；B：2\n  - A：3；B：4\n");

        let nested_quote = "> > | A | B |\n> > |---|---|\n> > | 1 | 2 |\n> > | 3 | 4 |\n";
        assert_eq!(adapt_post_markdown(nested_quote).as_ref(), "> > - A：1；B：2\n> > - A：3；B：4\n");

        let quoted_trailing_blank = "> 前文\n>\n> |   |\n> |---|\n";
        assert_eq!(adapt_post_markdown(quoted_trailing_blank).as_ref(), "> 前文\n");

        let quoted_trailing_header = "> 前文\n>\n> | H |\n> |---|\n";
        assert_eq!(adapt_post_markdown(quoted_trailing_header).as_ref(), "> 前文\n>\n> H\n");

        let multiline_setext = "第一行\n第二行\n===\n";
        assert_eq!(adapt_post_markdown(multiline_setext).as_ref(), "**第一行 第二行**\n");

        let heading_pipe = "## a \\| b\n";
        assert_eq!(adapt_post_markdown(heading_pipe).as_ref(), "**a \\| b**\n");
    }

    #[test]
    fn html_block_unclosed_lt_scales_linearly_and_preserves_text() {
        let lt_run = "<".repeat(8_000);
        let unclosed_open = format!("<div>\n{lt_run}");
        let start = std::time::Instant::now();
        let out_open = adapt_post_markdown(&unclosed_open);
        let elapsed_open = start.elapsed();
        assert_eq!(out_open.as_ref(), unclosed_open);
        assert!(
            elapsed_open < std::time::Duration::from_millis(40),
            "unclosed `<` inside HTML block degraded super-linearly: {elapsed_open:?}"
        );

        let closed_wrap = format!("<div>\n{lt_run}\n</div>");
        let start_closed = std::time::Instant::now();
        let out_closed = adapt_post_markdown(&closed_wrap);
        let elapsed_closed = start_closed.elapsed();
        assert_eq!(out_closed.as_ref(), lt_run);
        assert!(
            elapsed_closed < std::time::Duration::from_millis(40),
            "closed div wrapping unclosed `<` degraded super-linearly: {elapsed_closed:?}"
        );

        let unclosed_quotes = format!("<div>\n{}\n</div>", "<a title=\"x ".repeat(1_000));
        let start_q = std::time::Instant::now();
        let out_q = adapt_post_markdown(&unclosed_quotes);
        let elapsed_q = start_q.elapsed();
        assert_eq!(out_q.as_ref(), "<a title=\"x ".repeat(1_000));
        assert!(elapsed_q < std::time::Duration::from_millis(40), "unclosed quotes took {elapsed_q:?}");
    }

    #[test]
    fn header_only_and_blank_row_tables_preserve_header_text() {
        assert_eq!(adapt_post_markdown("| 列1 | 列2 |\n|---|---|").as_ref(), "列1；列2");
        assert_eq!(adapt_post_markdown("| 列1 | 列2 |\n|---|---|\n").as_ref(), "列1；列2\n");
        assert_eq!(adapt_post_markdown("| 列1 | 列2 |\n|---|---|\n|   |   |\n").as_ref(), "列1；列2\n");
        assert_eq!(adapt_post_markdown("| 列1 |   | 列3 |\n|---|---|---|\n").as_ref(), "列1；列3\n");
        assert_eq!(adapt_post_markdown("> | H1 | H2 |\n> |---|---|\n").as_ref(), "> H1；H2\n");
        assert_eq!(adapt_post_markdown("|   |   |\n|---|---|\n").as_ref(), "");
        assert_eq!(adapt_post_markdown("前文\n\n|   |   |\n|---|---|\n\n后文").as_ref(), "前文\n\n后文");
    }

    #[test]
    fn html_links_images_and_unclosed_comments_preserve_content() {
        assert_eq!(
            adapt_post_markdown("查看 <a href=\"https://example.com/r\">报告</a> 获取详情").as_ref(),
            "查看 [报告](https://example.com/r) 获取详情"
        );
        assert_eq!(adapt_post_markdown("<a href=\"https://example.com/r\"></a>").as_ref(), "https://example.com/r");
        assert_eq!(
            adapt_post_markdown("<a title=\"a > b\" href=\"https://example.com\">点这里</a>").as_ref(),
            "[点这里](https://example.com)"
        );
        assert_eq!(
            adapt_post_markdown("<div>\n查看 <a href=\"https://example.com/r\">报告</a>\n</div>").as_ref(),
            "查看 [报告](https://example.com/r)"
        );
        assert_eq!(
            adapt_post_markdown("| 链接 |\n|---|\n| <a href=\"https://example.com/r\">报告</a> |").as_ref(),
            "- 链接：[报告](https://example.com/r)"
        );
        assert_eq!(adapt_post_markdown("<a href=\"javascript:alert(1)\">点这里</a>").as_ref(), "点这里");
        assert_eq!(adapt_post_markdown("<a href=\"/docs/guide\">指南</a>").as_ref(), "指南 (/docs/guide)");
        assert_borrowed("<a href=\"https://example.com/r\">未闭合");

        assert_eq!(
            adapt_post_markdown("图：<img src=\"https://example.com/a.png\" alt=\"架构图\">").as_ref(),
            "图：[架构图](https://example.com/a.png)"
        );
        assert_eq!(
            adapt_post_markdown("<img src=\"https://example.com/a.png\" alt=\"架构图\">").as_ref(),
            "[架构图](https://example.com/a.png)"
        );
        assert_eq!(
            adapt_post_markdown("<img src=\"https://example.com/a.png\">").as_ref(),
            "https://example.com/a.png"
        );
        assert_eq!(
            adapt_post_markdown("<div><img src=\"assets/a.png\" alt=\"本地\"></div>").as_ref(),
            "本地 (assets/a.png)"
        );
        assert_borrowed("请勿传 <img>");

        assert_borrowed("<!-- note\n重要正文");
        assert_eq!(adapt_post_markdown("<!-- line1\nline2 -->\n正文").as_ref(), "正文");
    }

    #[test]
    fn unpaired_html_placeholders_and_generics_are_preserved_verbatim() {
        assert_borrowed("请传入 <title> 和 <link> 与 <time>");
        assert_borrowed("用法: deploy <main> <source> <data>");
        assert_borrowed("类型 Vec<S>, Box<P>, Arc<B>, Option<I>, Dict<K, V>");
        assert_borrowed("使用 <input name=\"foo\"> 与 <code lang=\"rust\">");
        assert_borrowed("Vec<S> 和 </S>");
        assert_eq!(adapt_post_markdown("Vec<S> 和 <s>删除</s>").as_ref(), "Vec<S> 和 删除");
        assert_eq!(adapt_post_markdown("<div><title>保留标题占位</div>").as_ref(), "<title>保留标题占位");
        assert_eq!(
            adapt_post_markdown("<title>真实标题</title> <SPAN style=\"color:red\">警告</SPAN>").as_ref(),
            "真实标题 警告"
        );
    }

    #[test]
    fn footnote_collapse_and_adjacent_block_html_edge_cases() {
        assert_eq!(adapt_post_markdown("引用[^1]\n\n[^1]:正文").as_ref(), "引用[1]\n\n[1] 正文");
        assert_eq!(adapt_post_markdown("参考[^1]\n\n[^1]:  \n    正文").as_ref(), "参考[1]\n\n[1] 正文");
        assert_eq!(adapt_post_markdown("> [^1]:\n>     引用内脚注").as_ref(), "> [1]\n>     引用内脚注");
        assert_eq!(
            adapt_post_markdown("参考[^1]\n\n[^1]:\n        缩进代码块").as_ref(),
            "参考[1]\n\n[1]\n    ```\n    缩进代码块\n    ```"
        );

        assert_eq!(adapt_post_markdown("<div>甲</div><div>乙</div>").as_ref(), "甲\n乙");
        assert_eq!(
            adapt_post_markdown("<table><tr><td>A</td><td>B</td></tr><tr><td>C</td><td>D</td></tr></table>").as_ref(),
            "A B\nC D"
        );
        assert_eq!(adapt_post_markdown("<details><summary>标题</summary>正文</details>").as_ref(), "标题\n正文");
        assert_eq!(adapt_post_markdown("<abbr title=\"Open API\">API</abbr>").as_ref(), "API (Open API)");
        assert_eq!(
            adapt_post_markdown(
                "<span>hi</span> [link <img src=\"https://example.com/a.png\" alt=\"pic\">](https://example.com/b)"
            )
            .as_ref(),
            "hi [link pic](https://example.com/b)"
        );
    }
}
