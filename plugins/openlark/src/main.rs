use std::process::ExitCode;

#[tokio::main]
async fn main() -> ExitCode {
    steve_plugin_openlark::cli::main().await
}
