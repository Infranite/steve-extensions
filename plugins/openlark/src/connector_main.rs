use std::process::ExitCode;

use steve_plugin_openlark::config::Mode;

#[tokio::main]
async fn main() -> ExitCode {
    steve_plugin_openlark::cli::main(Mode::Connector).await
}
