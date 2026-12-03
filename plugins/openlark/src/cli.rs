//! Process entry point for the unified `steve-plugin-openlark` provider binary:
//! logging, `StartupBootstrap` / flag loading, Unix Socket or loopback WS serving,
//! and graceful shutdown on signals or stdin EOF.

use std::future::Future;
use std::io::BufRead;
use std::path::Path;
use std::process::ExitCode;
use std::sync::Arc;

use clap::Parser;
use steve_channel_api::{ChannelDriver, StartupBootstrap};
use steve_channel_wire::{UnixChannelServer, WsChannelServer};
use tokio::net::TcpListener;
use tokio::sync::{oneshot, watch};

use crate::config::{Args, BindTarget, ConfigError, Settings};
use crate::driver::OpenLarkDriver;

/// Maximum byte length accepted for the single-line `StartupBootstrap` JSON frame on stdin.
const MAX_BOOTSTRAP_LINE_BYTES: usize = 64 * 1024;

/// Runs `steve-plugin-openlark` to completion.
pub async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();

    let args = Args::parse();
    let use_bootstrap =
        args.bootstrap_stdin || (args.config.is_none() && args.listen.is_none() && args.companion_endpoint.is_none());

    let (loaded, watch_stdin) = if use_bootstrap {
        match read_bootstrap_from_stdin() {
            Ok(bootstrap) => (
                Settings::from_bootstrap_with_companion(
                    bootstrap,
                    args.companion_endpoint.as_deref(),
                    args.companion_token_file.as_deref().filter(|p| !p.as_os_str().is_empty()),
                ),
                true,
            ),
            Err(e) => {
                tracing::error!("{e}");
                return ExitCode::from(2);
            }
        }
    } else {
        (Settings::load_from_args(&args), args.supervised)
    };

    let (target, settings) = match loaded {
        Ok(pair) => pair,
        Err(e) => {
            tracing::error!("{e}");
            return ExitCode::from(2);
        }
    };

    let (stop_tx, stop_rx) = watch::channel(false);
    let driver = OpenLarkDriver::start(settings, stop_rx);

    let result = match target {
        #[cfg(unix)]
        BindTarget::Unix(path) => serve_unix_until(&path, driver.clone(), shutdown_signal(watch_stdin)).await,
        BindTarget::Ws { addr, token } => {
            let listener = match TcpListener::bind(addr).await {
                Ok(l) => l,
                Err(e) => {
                    tracing::error!("cannot bind {addr}: {e}");
                    let _ = stop_tx.send(true);
                    return ExitCode::from(1);
                }
            };
            serve_ws_until(listener, token.as_str().to_string(), driver.clone(), shutdown_signal(watch_stdin)).await
        }
    };

    let _ = stop_tx.send(true);
    if let Err(e) = result {
        tracing::error!("server error: {e}");
        return ExitCode::from(1);
    }
    ExitCode::SUCCESS
}

/// Serves `channel.v2` NDJSON + `SMV2` binary media over a Unix Domain Socket (`0600`) until
/// `shutdown` resolves, letting [`UnixChannelServer`] own safe stale-socket validation and cleanup.
#[cfg(unix)]
pub async fn serve_unix_until<F>(socket_path: &Path, driver: Arc<dyn ChannelDriver>, shutdown: F) -> std::io::Result<()>
where
    F: Future<Output = ()>,
{
    if let Some(parent) = socket_path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }
    let server = UnixChannelServer::bind(socket_path, driver)?;
    tracing::info!("listening on unix://{}", server.socket_path().display());
    shutdown.await;
    drop(server);
    Ok(())
}

/// Serves `channel.v2` WebSocket (`/ws`) + HTTP media (`/v2/media`) over `listener` until
/// `shutdown` resolves.
pub async fn serve_ws_until<F>(
    listener: TcpListener,
    token: String,
    driver: Arc<dyn ChannelDriver>,
    shutdown: F,
) -> std::io::Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    let addr = listener.local_addr()?;
    let app = WsChannelServer::router(token, driver);
    tracing::info!("listening on ws://{addr}/ws");
    axum::serve(listener, app).with_graceful_shutdown(shutdown).await
}

fn read_bootstrap_from_stdin() -> Result<StartupBootstrap, ConfigError> {
    let stdin = std::io::stdin();
    let mut handle = stdin.lock();
    let mut line = String::new();
    let n = handle.read_line(&mut line).map_err(|_| ConfigError::Bootstrap("failed to read stdin bootstrap line"))?;
    if n == 0 || line.trim().is_empty() {
        return Err(ConfigError::Bootstrap("empty stdin before StartupBootstrap line"));
    }
    if line.len() > MAX_BOOTSTRAP_LINE_BYTES {
        return Err(ConfigError::Bootstrap("StartupBootstrap line exceeds 64 KiB cap"));
    }
    serde_json::from_str::<StartupBootstrap>(line.trim())
        .map_err(|_| ConfigError::Bootstrap("malformed StartupBootstrap JSON"))
}

async fn shutdown_signal(watch_stdin: bool) {
    let (eof_tx, eof_rx) = oneshot::channel::<()>();
    if watch_stdin {
        std::thread::spawn(move || {
            use std::io::Read;
            let mut stdin = std::io::stdin().lock();
            let mut buf = [0u8; 64];
            loop {
                match stdin.read(&mut buf) {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {}
                }
            }
            let _ = eof_tx.send(());
        });
    }
    let stdin_eof = async move {
        if watch_stdin {
            let _ = eof_rx.await;
        } else {
            std::future::pending::<()>().await;
        }
    };

    #[cfg(unix)]
    let term = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut s) => {
                let _ = s.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>();

    tokio::select! {
        _ = tokio::signal::ctrl_c() => tracing::info!("received SIGINT; shutting down"),
        _ = term => tracing::info!("received SIGTERM; shutting down"),
        _ = stdin_eof => tracing::info!("stdin closed; shutting down"),
    }
}
