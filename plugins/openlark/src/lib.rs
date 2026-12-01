//! `steve-plugin-openlark`: a Steve channel plugin that lets the Hub use Feishu / Lark as the
//! signed-in user.
//!
//! Towards the Hub it is a server of Steve's external channel protocol v1 (`ext`); towards Lark
//! it is a client of an openlark-gateway (`gateway`). One process bridges one gateway
//! credential, which is one signed-in user. References like §5.4 in the comments are sections
//! of the external channel protocol.

pub mod bridge;
pub mod cli;
pub mod config;
pub mod connector;
pub mod ext;
pub mod feed;
pub mod gateway;
pub mod history;
pub mod map;
pub mod media;
pub mod reads;
pub mod store;
pub mod writes;

/// Plugin version injected at release time (`STEVE_PLUGIN_VERSION`), falling back to Cargo's
/// placeholder version during local development.
pub const PLUGIN_VERSION: &str = match option_env!("STEVE_PLUGIN_VERSION") {
    Some(v) if !v.is_empty() => v,
    _ => env!("CARGO_PKG_VERSION"),
};

pub use bridge::run;
