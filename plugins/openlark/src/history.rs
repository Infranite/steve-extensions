//! `messages.history` (§4.3): a time range, served from a gateway that pages a chat by position.
//!
//! The gateway reads a chat page by page from its newest message backwards (`before`) or from a
//! known place forwards (`after`); it cannot start at a time. So the first call of a range walks
//! back from the newest page until it reaches the range's start, and every later call follows
//! the gateway's own cursor, carried in the page token. This relies on a chat's messages being
//! in creation order by position. Replies inside a thread are not part of a chat's history at
//! the gateway, so they are not in the result either.

use futures::StreamExt;
use serde_json::{Value, json};

use crate::bridge::Bridge;
use crate::ext::proto::{HISTORY_MAX_LIMIT, Reason, Rpc, RpcError, str_param};
use crate::gateway::wire::HistoryPage;
use crate::map::{self, Ctx};

/// The longest range of one read.
const MAX_RANGE_MS: i64 = 31 * 24 * 3600 * 1000;
/// How many gateway pages the first call may walk back before it gives up on reaching the
/// start of the range and answers `complete: false`.
pub const MAX_WALK_PAGES: usize = 40;
/// Maximum concurrent gateway history calls in one bracket/gap-fill wave.
const WALK_PARALLEL: usize = 8;
/// Non-linear backward probe offsets (0-indexed from newest page 0) covering up to `MAX_WALK_PAGES`.
const PROBE_OFFSETS: &[usize] = &[1, 3, 6, 10, 15, 22, 30, 39];
const TOKEN_MAX: usize = 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Order {
    Asc,
    Desc,
}

/// What a page token says: the read it belongs to and where the gateway continues.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Token {
    order: Order,
    from_ms: i64,
    to_ms: i64,
    chat: String,
    /// The walk back stopped early, so the range's oldest part is missing.
    incomplete: bool,
    cursor: String,
}

impl Token {
    fn encode(&self) -> String {
        let order = if self.order == Order::Asc { 'a' } else { 'd' };
        let incomplete = u8::from(self.incomplete);
        format!("h1:{order}:{}:{}:{}:{incomplete}:{}", self.from_ms, self.to_ms, self.chat, self.cursor)
    }

    fn parse(s: &str) -> Option<Token> {
        let mut parts = s.splitn(7, ':');
        if parts.next()? != "h1" {
            return None;
        }
        let order = match parts.next()? {
            "a" => Order::Asc,
            "d" => Order::Desc,
            _ => return None,
        };
        let from_ms = parts.next()?.parse().ok()?;
        let to_ms = parts.next()?.parse().ok()?;
        let chat = parts.next()?.to_string();
        let incomplete = match parts.next()? {
            "0" => false,
            "1" => true,
            _ => return None,
        };
        let cursor = parts.next().filter(|c| !c.is_empty())?.to_string();
        Some(Token { order, from_ms, to_ms, chat, incomplete, cursor })
    }
}

struct Read<'a> {
    bridge: &'a Bridge,
    chat: &'a str,
    limit: usize,
    /// A page token of this read is in use, so a cursor the gateway refuses is a stale token.
    continued: bool,
}

fn parse_pos_cursor(s: &str) -> Option<(char, i64)> {
    let mut chars = s.chars();
    let prefix = chars.next()?;
    if !matches!(prefix, 'p' | 'q') {
        return None;
    }
    let pos: i64 = chars.as_str().parse().ok()?;
    (pos > 0).then_some((prefix, pos))
}

fn probe_cursor_at(prefix: char, prev0_pos: i64, limit: usize, offset: usize) -> Option<String> {
    if offset == 0 || offset >= MAX_WALK_PAGES {
        return None;
    }
    let step = i64::try_from((offset - 1).checked_mul(limit)?).ok()?;
    let pos = prev0_pos.checked_sub(step)?;
    (pos >= 1).then(|| format!("{prefix}{pos}"))
}

impl Read<'_> {
    async fn page(&self, before: Option<&str>, after: Option<&str>) -> Rpc<HistoryPage> {
        let mut params = json!({"chat": self.chat, "limit": self.limit});
        if let Some(before) = before {
            params["before"] = before.into();
        }
        if let Some(after) = after {
            params["after"] = after.into();
        }
        match self.bridge.gw("messages.history", params).await {
            Err(e) if self.continued && e.reason == Reason::Invalid => Err(stale()),
            r => r,
        }
    }

    async fn fetch_offsets(&self, reqs: Vec<(usize, String)>) -> Rpc<Vec<(usize, HistoryPage)>> {
        let pages: Vec<Rpc<(usize, HistoryPage)>> = futures::stream::iter(reqs)
            .map(|(k, cursor)| async move {
                let page = self.page(Some(&cursor), None).await?;
                Ok((k, page))
            })
            .buffered(WALK_PARALLEL)
            .collect()
            .await;
        pages.into_iter().collect()
    }

    async fn walk_back_serial(&self, page0: HistoryPage, until: i64) -> Rpc<Option<(HistoryPage, bool)>> {
        let mut reached = page0;
        let Some(mut before) = reached.prev.clone() else {
            return Ok(Some((reached, true)));
        };
        for walked in 2..=MAX_WALK_PAGES {
            let page = self.page(Some(&before), None).await?;
            let Some(oldest) = page.items.first().map(|m| m.created_ms) else {
                return Ok(Some((reached, true)));
            };
            let prev = page.prev.clone();
            reached = page;
            if oldest < until {
                return Ok(Some((reached, true)));
            }
            match prev {
                None => return Ok(Some((reached, true))),
                Some(_) if walked >= MAX_WALK_PAGES => return Ok(Some((reached, false))),
                Some(prev) => before = prev,
            }
        }
        Ok(Some((reached, false)))
    }

    /// Walks back from the newest page to the first page that has a message created before
    /// `until`, or to the oldest page. `None` when the chat is empty; `false` when the walk
    /// was cut short at `MAX_WALK_PAGES`.
    async fn walk_back(&self, until: i64) -> Rpc<Option<(HistoryPage, bool)>> {
        let page0 = self.page(None, None).await?;
        let Some(oldest0) = page0.items.first().map(|m| m.created_ms) else {
            return Ok(None);
        };
        if oldest0 < until || page0.prev.is_none() {
            return Ok(Some((page0, true)));
        }
        if MAX_WALK_PAGES <= 1 {
            return Ok(Some((page0, false)));
        }
        let Some((prefix, prev0_pos)) = page0.prev.as_deref().and_then(parse_pos_cursor) else {
            return self.walk_back_serial(page0, until).await;
        };

        let probe_reqs: Vec<(usize, String)> = PROBE_OFFSETS
            .iter()
            .filter_map(|&k| probe_cursor_at(prefix, prev0_pos, self.limit, k).map(|c| (k, c)))
            .collect();
        if probe_reqs.is_empty() {
            return Ok(Some((page0, true)));
        }
        let wave1 = self.fetch_offsets(probe_reqs).await?;

        let mut lo: (usize, HistoryPage) = (0, page0);
        let mut hi: Option<(usize, HistoryPage)> = None;
        for (k, pg) in wave1 {
            let stop = pg.items.first().is_none_or(|m| m.created_ms < until || pg.prev.is_none());
            if stop {
                hi = Some((k, pg));
                break;
            }
            lo = (k, pg);
        }

        match hi {
            Some((hi_k, hi_page)) => {
                if hi_k == lo.0 + 1 {
                    return Ok(Some((if hi_page.items.is_empty() { lo.1 } else { hi_page }, true)));
                }
                let fill_reqs: Vec<(usize, String)> = ((lo.0 + 1)..hi_k)
                    .filter_map(|k| probe_cursor_at(prefix, prev0_pos, self.limit, k).map(|c| (k, c)))
                    .collect();
                let mut best = lo.1;
                for (_, pg) in self.fetch_offsets(fill_reqs).await? {
                    let Some(oldest) = pg.items.first().map(|m| m.created_ms) else {
                        return Ok(Some((best, true)));
                    };
                    let no_prev = pg.prev.is_none();
                    best = pg;
                    if oldest < until || no_prev {
                        return Ok(Some((best, true)));
                    }
                }
                Ok(Some((if hi_page.items.is_empty() { best } else { hi_page }, true)))
            }
            None => {
                if lo.0 + 1 >= MAX_WALK_PAGES {
                    return Ok(Some((lo.1, false)));
                }
                let tail_reqs: Vec<(usize, String)> = ((lo.0 + 1)..MAX_WALK_PAGES)
                    .filter_map(|k| probe_cursor_at(prefix, prev0_pos, self.limit, k).map(|c| (k, c)))
                    .collect();
                let mut best = lo.1;
                for (k, pg) in self.fetch_offsets(tail_reqs).await? {
                    let Some(oldest) = pg.items.first().map(|m| m.created_ms) else {
                        return Ok(Some((best, true)));
                    };
                    let no_prev = pg.prev.is_none();
                    best = pg;
                    if oldest < until || no_prev {
                        return Ok(Some((best, true)));
                    }
                    if k + 1 >= MAX_WALK_PAGES {
                        return Ok(Some((best, false)));
                    }
                }
                Ok(Some((best, true)))
            }
        }
    }
}

fn stale() -> RpcError {
    RpcError::new(Reason::UnknownCursor, "the page token does not belong to this read")
}

impl Bridge {
    pub async fn history(&self, params: &Value) -> Rpc {
        let chat_id = str_param(params, "chat_id")?;
        let time = |key: &str| {
            params
                .get(key)
                .and_then(Value::as_i64)
                .filter(|t| *t >= 0)
                .ok_or_else(|| RpcError::invalid(format!("`{key}` is missing")))
        };
        let (from_ms, to_ms) = (time("from_ms")?, time("to_ms")?);
        if from_ms > to_ms || to_ms - from_ms > MAX_RANGE_MS {
            return Err(RpcError::invalid("the range must run forwards and cover at most 31 days"));
        }
        let limit = match params.get("limit") {
            None | Some(Value::Null) => 50,
            Some(l) => match l.as_u64() {
                Some(0) | None => return Err(RpcError::invalid("`limit` must be at least 1")),
                Some(l) => usize::try_from(l).unwrap_or(usize::MAX).min(HISTORY_MAX_LIMIT),
            },
        };
        let order = match params.get("order").and_then(Value::as_str) {
            None | Some("asc") => Order::Asc,
            Some("desc") => Order::Desc,
            Some(_) => return Err(RpcError::invalid("`order` is asc or desc")),
        };
        let chat = self.chat_by_ext(chat_id).await?;
        let token = match params.get("page_token") {
            None | Some(Value::Null) => None,
            Some(t) => {
                let token = t.as_str().and_then(Token::parse).ok_or_else(stale)?;
                let same = token.order == order
                    && token.from_ms == from_ms
                    && token.to_ms == to_ms
                    && token.chat == chat.internal;
                if !same {
                    return Err(stale());
                }
                Some(token)
            }
        };

        let read = Read { bridge: self, chat: &chat.internal, limit, continued: token.is_some() };
        let mut incomplete = token.as_ref().is_some_and(|t| t.incomplete);
        let page = match (&token, order) {
            (Some(t), Order::Asc) => Some(read.page(None, Some(&t.cursor)).await?),
            (Some(t), Order::Desc) => Some(read.page(Some(&t.cursor), None).await?),
            (None, _) => {
                // ascending starts at the range's oldest page, descending at its newest
                let until = if order == Order::Asc { from_ms } else { to_ms };
                match read.walk_back(until).await? {
                    Some((page, whole)) => {
                        // a cut walk only matters when it was looking for the start
                        incomplete = !whole && order == Order::Asc;
                        Some(page)
                    }
                    None => None,
                }
            }
        };
        let Some(page) = page.filter(|p| !p.items.is_empty()) else {
            return Ok(json!({"messages": [], "next_page_token": null, "complete": !incomplete}));
        };

        let oldest = page.items.first().map_or(i64::MAX, |m| m.created_ms);
        let newest = page.items.last().map_or(i64::MIN, |m| m.created_ms);
        // the gateway's cursor to the next page of this read, unless the range ends here
        let cursor = match order {
            Order::Asc if newest < to_ms => page.next.clone(),
            Order::Desc if oldest >= from_ms => page.prev.clone(),
            _ => None,
        };
        let next_page_token = match cursor {
            Some(cursor) if token.as_ref().is_some_and(|t| t.cursor == cursor) => None,
            Some(cursor) => {
                let token = Token { order, from_ms, to_ms, chat: chat.internal.clone(), incomplete, cursor }.encode();
                if token.len() > TOKEN_MAX {
                    return Err(RpcError::new(Reason::Internal, "the gateway's cursor is too long to hand on"));
                }
                Some(token)
            }
            None => None,
        };

        let identity = self.identity().ok();
        let cx = Ctx { me: identity.as_ref(), chat: &chat };
        let in_range =
            page.items.iter().filter(|m| m.chat == chat.internal && (from_ms..to_ms).contains(&m.created_ms));
        let mut messages: Vec<Value> = in_range.map(|m| map::message(m, &cx, false)).collect();
        if order == Order::Desc {
            messages.reverse();
        }
        Ok(json!({"messages": messages, "next_page_token": next_page_token, "complete": !incomplete}))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_token_names_its_read_and_the_gateways_cursor() {
        let t = Token {
            order: Order::Asc,
            from_ms: 10,
            to_ms: 20,
            chat: "7".into(),
            incomplete: true,
            cursor: "p:12:x".into(),
        };
        let s = t.encode();
        assert_eq!(s, "h1:a:10:20:7:1:p:12:x");
        assert_eq!(Token::parse(&s), Some(t));
        let d = Token::parse("h1:d:10:20:7:0:p3").unwrap();
        assert_eq!((d.order, d.incomplete, d.cursor.as_str()), (Order::Desc, false, "p3"));
        for bad in [
            "",
            "p:3",
            "h2:a:10:20:7:0:p3",
            "h1:x:10:20:7:0:p3",
            "h1:a:ten:20:7:0:p3",
            "h1:a:10:20:7:2:p3",
            "h1:a:10:20:7:0:",
            "h1:a:10:20:7:0",
        ] {
            assert_eq!(Token::parse(bad), None, "{bad}");
        }
    }

    #[test]
    fn probe_cursor_math_handles_p_and_q_prefixes_and_bounds() {
        assert_eq!(parse_pos_cursor("p200"), Some(('p', 200)));
        assert_eq!(parse_pos_cursor("q42"), Some(('q', 42)));
        assert_eq!(parse_pos_cursor("p0"), None);
        assert_eq!(parse_pos_cursor("x10"), None);
        assert_eq!(parse_pos_cursor("p"), None);

        assert_eq!(probe_cursor_at('p', 200, 50, 0), None);
        assert_eq!(probe_cursor_at('p', 200, 50, 1).as_deref(), Some("p200"));
        assert_eq!(probe_cursor_at('p', 200, 50, 3).as_deref(), Some("p100"));
        assert_eq!(probe_cursor_at('p', 51, 50, 2).as_deref(), Some("p1"));
        assert_eq!(probe_cursor_at('p', 50, 50, 2), None);
        assert_eq!(probe_cursor_at('p', 5000, 50, MAX_WALK_PAGES), None);
    }
}
