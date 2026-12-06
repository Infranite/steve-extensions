//! `steve-plugin-openlark`: unified Steve `provider` plugin (`protocol: 2`) bridging Feishu / Lark
//! via a single `openlark-gateway` connection.
//!
//! Exposes IM (`channel.v2`), Calendar (`calendar.v1`), and read-only multi-domain workplace ops
//! (`workspace_ops.v1`) in one process over either Unix Domain Socket (`NDJSON` + `SMV2` binary
//! media) or loopback WebSocket (`/ws` + `/v2/media`).

pub mod card;
pub mod chat_map;
pub mod cli;
pub mod config;
pub mod connector;
pub mod dedup;
pub mod driver;
pub mod emoji;
pub mod gateway;
pub mod idem;
pub mod map;
pub mod name_book;
pub mod post_markdown;
pub mod store;

/// Plugin version injected at release time (`STEVE_PLUGIN_VERSION`), falling back to Cargo's
/// placeholder version during local development.
pub const PLUGIN_VERSION: &str = match option_env!("STEVE_PLUGIN_VERSION") {
    Some(v) if !v.is_empty() => v,
    _ => env!("CARGO_PKG_VERSION"),
};
