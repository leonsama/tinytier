mod config;
mod error;
mod identity;
mod protocol;
mod proxy;
mod router;
mod runtime;
mod security;
mod transport;
mod tunnel;

use config::AppConfig;
use error::AppError;
use runtime::App;

#[tokio::main]
async fn main() -> Result<(), AppError> {
    let config = AppConfig::from_sources()?;
    let filter = std::env::var("RUST_LOG").unwrap_or_else(|_| config.log_level.clone());
    let proxy_command = config.proxy_command.clone();

    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::new(filter))
        .with_target(false)
        .compact()
        .with_writer(std::io::stderr)
        .init();

    let app = App::new(config)?;

    tracing::info!(startup = %app.describe(), "tinytier skeleton configured");
    match proxy_command {
        Some(proxy_command) => app.run_proxy_command(proxy_command).await,
        None => app.run().await,
    }
}
