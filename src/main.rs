mod audio_cache;
mod daemons;
mod hang_guard;
mod mqtt;
mod outbox;
mod runner;
mod wasm_host;

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[tokio::main(flavor = "current_thread")]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .with_target(false)
        .without_time()
        .init();

    let cfg = runner::Config::from_env();
    if let Err(e) = runner::run(cfg).await {
        tracing::error!("fatal: {e}");
        std::process::exit(1);
    }
}
