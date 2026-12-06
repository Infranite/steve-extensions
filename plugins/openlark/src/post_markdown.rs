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

/// Sorted lowercase HTML tag names recognized for stripping/degradation inside `HtmlBlock` and
/// `InlineHtml`. Tags outside this allowlist (such as Rust generics `Vec<String>` or Feishu
/// `<at user_id="...">` elements) are preserved verbatim.
const KNOWN_HTML_TAGS: &[&str] = &[
    "a",
    "abbr",
    "address",
    "article",
    "aside",
    "b",
    "base",
    "basefont",
    "bdi",
    "bdo",
    "blockquote",
    "body",
    "br",
    "button",
    "caption",
    "center",
    "cite",
    "code",
    "col",
    "colgroup",
    "data",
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
    "mark",
    "menu",
    "menuitem",
    "meta",
    "nav",
    "noframes",
    "ol",
    "optgroup",
    "option",
    "p",
    "param",
    "pre",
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
    "small",
    "source",
    "span",
    "strike",
    "strong",
    "style",
    "sub",
    "summary",
    "sup",
    "table",
    "tbody",
    "td",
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
    /// Indented code blocks are excluded so four-space indented plain text (such as pasted logs)
    /// without any explicit rich blocks stays `Content::Text` verbatim.
    pub fn has_plain_promotion_rewrite(&self) -> bool {
        self.tables > 0
            || self.headings > 0
            || self.task_items > 0
            || self.footnotes > 0
            || self.html_nodes > 0
            || self.images > 0
            || self.email_autolinks > 0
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

    while let Some((event, range)) = iter.next() {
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
                );
                if let Some(has_output) = kept {
                    trailing_removed = !has_output;
                }
            }
            Event::InlineHtml(raw) => match classify_html_tag(&raw) {
                HtmlAction::Preserve => {
                    trailing_removed = false;
                }
                HtmlAction::LineBreak => {
                    trailing_removed = false;
                    stats.html_nodes += 1;
                    let buf = ensure_out(&mut out, input, &mut cursor, range.start);
                    buf.push('\n');
                    cursor = range.end;
                }
                HtmlAction::Rule => {
                    trailing_removed = false;
                    stats.html_nodes += 1;
                    let buf = ensure_out(&mut out, input, &mut cursor, range.start);
                    buf.push_str("---");
                    cursor = range.end;
                }
                HtmlAction::Strip => {
                    stats.html_nodes += 1;
                    let _ = ensure_out(&mut out, input, &mut cursor, range.start);
                    cursor = range.end;
                }
            },
            Event::Start(Tag::Link { link_type: LinkType::Email, dest_url, .. }) => {
                trailing_removed = false;
                stats.email_autolinks += 1;
                skip_nested_tag(&mut iter, TagEnd::Link);
                let buf = ensure_out(&mut out, input, &mut cursor, range.start);
                buf.push_str(&dest_url);
                cursor = range.end;
            }
            Event::Start(Tag::Image { dest_url, .. }) => {
                trailing_removed = false;
                stats.images += 1;
                scratch.clear();
                collect_image_alt(&mut iter, &mut scratch);
                let buf = ensure_out(&mut out, input, &mut cursor, range.start);
                format_degraded_image(buf, trim_ascii_horiz(&scratch), &dest_url, false);
                cursor = range.end;
            }
            Event::Text(_)
            | Event::Code(_)
            | Event::Rule
            | Event::Start(Tag::Paragraph)
            | Event::Start(Tag::Link { .. }) => {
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

/// If a footnote definition starts on a new indented line (`[^1]:\n    body`), collapses that line
/// break + horizontal indent to a single space so `[1]` and `body` stay on the same line.
fn collapse_footnote_break(input: &str, buf: &mut String, marker_end: usize, def_end: usize) -> usize {
    let tail = &input[marker_end..def_end];
    let after_eol = if let Some(rest) = tail.strip_prefix("\r\n") {
        marker_end + 2 + rest.bytes().take_while(|&b| b == b' ' || b == b'\t').count()
    } else if let Some(rest) = tail.strip_prefix('\n') {
        marker_end + 1 + rest.bytes().take_while(|&b| b == b' ' || b == b'\t').count()
    } else {
        return marker_end;
    };

    if after_eol < def_end && !matches!(input.as_bytes()[after_eol], b'\n' | b'\r') {
        buf.push(' ');
        after_eol
    } else {
        marker_end
    }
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
        finalize_empty_block_removal(input, table_end, buf, buf_len_before, cursor, containers);
        return false;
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
                        let (_, nested_end) = render_inline_events(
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
                        );
                        prev_end = prev_end.max(nested_end).max(range.end);
                    } else {
                        dst.push('[');
                        let child_start = range.start.saturating_add(1).min(range.end);
                        let (last_child_end, _) = render_inline_events(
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
                match classify_html_tag(&raw) {
                    HtmlAction::Preserve => dst.push_str(&raw),
                    HtmlAction::LineBreak => {
                        stats.html_nodes += 1;
                        if !dst.ends_with([' ', '\t']) {
                            dst.push(' ');
                        }
                    }
                    HtmlAction::Rule => {
                        stats.html_nodes += 1;
                        dst.push_str("---");
                    }
                    HtmlAction::Strip => {
                        stats.html_nodes += 1;
                    }
                }
                prev_end = prev_end.max(range.end);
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

#[derive(Clone, Copy, PartialEq, Eq)]
enum HtmlAction {
    Preserve,
    Strip,
    LineBreak,
    Rule,
}

fn classify_html_tag(raw: &str) -> HtmlAction {
    let trimmed = raw.trim();
    if trimmed.starts_with("<!--") && trimmed.ends_with("-->") {
        return HtmlAction::Strip;
    }
    let bytes = trimmed.as_bytes();
    if bytes.len() < 3 || bytes[0] != b'<' || bytes[bytes.len() - 1] != b'>' {
        return HtmlAction::Preserve;
    }
    let mut i = 1usize;
    let is_closing = bytes[i] == b'/';
    if is_closing {
        i += 1;
    }
    if i >= bytes.len() || !bytes[i].is_ascii_alphabetic() {
        return HtmlAction::Preserve;
    }
    let mut name_buf = [0u8; MAX_HTML_TAG_NAME_BYTES];
    let mut name_len = 0usize;
    while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'-') {
        if name_len >= MAX_HTML_TAG_NAME_BYTES {
            return HtmlAction::Preserve;
        }
        name_buf[name_len] = bytes[i].to_ascii_lowercase();
        name_len += 1;
        i += 1;
    }
    if i >= bytes.len() || !matches!(bytes[i], b' ' | b'\t' | b'\r' | b'\n' | b'/' | b'>') {
        return HtmlAction::Preserve;
    }
    let Ok(name) = std::str::from_utf8(&name_buf[..name_len]) else {
        return HtmlAction::Preserve;
    };
    if KNOWN_HTML_TAGS.binary_search(&name).is_err() {
        return HtmlAction::Preserve;
    }
    if !is_closing && name == "br" {
        HtmlAction::LineBreak
    } else if !is_closing && name == "hr" {
        HtmlAction::Rule
    } else {
        HtmlAction::Strip
    }
}

fn find_html_tag_end(bytes: &[u8], lt_idx: usize) -> Option<usize> {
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
                } else if b == b'>' {
                    return Some(i + 1);
                }
            }
        }
        i += 1;
    }
    None
}

/// Processes a CommonMark HTML block.
///
/// Returns:
/// - `None`: no known HTML tags or comments appeared (fast path preserved untouched).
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

    let mut matched_known = false;
    {
        let raw_bytes = scratch.as_bytes();
        let mut i = 0usize;
        while i < raw_bytes.len() {
            if raw_bytes[i..].starts_with(b"<!--") {
                matched_known = true;
                break;
            } else if raw_bytes[i] == b'<' {
                if let Some(end) = find_html_tag_end(raw_bytes, i) {
                    if classify_html_tag(&scratch[i..end]) != HtmlAction::Preserve {
                        matched_known = true;
                        break;
                    }
                    i = end;
                } else {
                    i += 1;
                }
            } else {
                i += 1;
            }
        }
    }
    if !matched_known {
        return None;
    }

    stats.html_nodes += 1;

    let buf_len_before = out.as_ref().map_or(0, String::len);
    let _ = ensure_out(out, input, cursor, range.start);
    let cont_prefix = build_continuation_prefix(input, range.start, containers, prefix_scratch);
    let buf = out.as_mut().expect("output initialized");
    let block_out_start = buf.len();

    let mut in_comment = false;
    let mut emitted_lines = 0usize;
    let body = scratch.as_str();
    let body_no_last_nl = body.strip_suffix('\n').unwrap_or(body);

    for line in body_no_last_nl.split('\n') {
        let line_out_start = buf.len();
        if emitted_lines > 0 {
            buf.push('\n');
            buf.push_str(cont_prefix);
        }
        let content_start = buf.len();
        let mut line_stripped_known = false;
        let line_bytes = line.as_bytes();
        let mut i = 0usize;
        let mut copy_from = 0usize;

        while i < line_bytes.len() {
            if in_comment {
                line_stripped_known = true;
                if let Some(rel) = line_bytes[i..].windows(3).position(|w| w == b"-->") {
                    i += rel + 3;
                    copy_from = i;
                    in_comment = false;
                } else {
                    copy_from = line_bytes.len();
                    break;
                }
            } else if line_bytes[i..].starts_with(b"<!--") {
                buf.push_str(&line[copy_from..i]);
                line_stripped_known = true;
                if let Some(rel) = line_bytes[i + 4..].windows(3).position(|w| w == b"-->") {
                    i += 4 + rel + 3;
                    copy_from = i;
                } else {
                    copy_from = line_bytes.len();
                    in_comment = true;
                    break;
                }
            } else if line_bytes[i] == b'<' {
                if let Some(end) = find_html_tag_end(line_bytes, i) {
                    match classify_html_tag(&line[i..end]) {
                        HtmlAction::Preserve => {
                            i = end;
                        }
                        HtmlAction::Strip => {
                            buf.push_str(&line[copy_from..i]);
                            line_stripped_known = true;
                            i = end;
                            copy_from = end;
                        }
                        HtmlAction::LineBreak => {
                            buf.push_str(&line[copy_from..i]);
                            buf.push('\n');
                            buf.push_str(cont_prefix);
                            line_stripped_known = true;
                            i = end;
                            copy_from = end;
                        }
                        HtmlAction::Rule => {
                            buf.push_str(&line[copy_from..i]);
                            buf.push_str("---");
                            line_stripped_known = true;
                            i = end;
                            copy_from = end;
                        }
                    }
                } else {
                    i += 1;
                }
            } else {
                i += 1;
            }
        }
        if copy_from < line_bytes.len() {
            buf.push_str(&line[copy_from..]);
        }

        if line_stripped_known && buf[content_start..].bytes().all(|b| b == b' ' || b == b'\t') {
            buf.truncate(line_out_start);
        } else {
            emitted_lines += 1;
        }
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
        for pair in KNOWN_HTML_TAGS.windows(2) {
            assert!(pair[0] < pair[1], "KNOWN_HTML_TAGS out of order or duplicate: {:?} >= {:?}", pair[0], pair[1]);
        }
        for tag in KNOWN_HTML_TAGS {
            assert!(!tag.is_empty());
            assert!(tag.len() <= MAX_HTML_TAG_NAME_BYTES);
            assert!(tag.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-'));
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
        assert_eq!(adapt_post_markdown("| 列1 | 列2 |\n|---|---|\n").as_ref(), "");
        assert_eq!(adapt_post_markdown("| 列1 | 列2 |\n|---|---|\n|   |   |\n").as_ref(), "");
        assert_eq!(adapt_post_markdown("| 列1 | 列2 |\n|---|---|\n\n正文").as_ref(), "正文");
        assert_eq!(adapt_post_markdown("前文\n\n| 列1 | 列2 |\n|---|---|\n\n后文").as_ref(), "前文\n\n后文");
        assert_eq!(adapt_post_markdown("前文\n\n| 列1 | 列2 |\n|---|---|\n").as_ref(), "前文\n");
        assert_eq!(adapt_post_markdown("前文\n\n| 列1 | 列2 |\n|---|---|").as_ref(), "前文");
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
        assert_eq!(adapt_post_markdown(html_attr).as_ref(), "点这里");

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

        let quoted_trailing_empty = "> 前文\n>\n> | H |\n> |---|\n";
        assert_eq!(adapt_post_markdown(quoted_trailing_empty).as_ref(), "> 前文\n");

        let multiline_setext = "第一行\n第二行\n===\n";
        assert_eq!(adapt_post_markdown(multiline_setext).as_ref(), "**第一行 第二行**\n");

        let heading_pipe = "## a \\| b\n";
        assert_eq!(adapt_post_markdown(heading_pipe).as_ref(), "**a \\| b**\n");
    }
}
