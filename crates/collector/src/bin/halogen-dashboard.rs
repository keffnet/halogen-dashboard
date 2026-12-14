use clap::{Parser, Subcommand};
use halogen_dashboard::types::ScrapeIntervals;
use std::{net::SocketAddr, num::NonZeroU32, path::PathBuf};

#[derive(Parser)]
#[command(version, about = "The sole Collector for Halogen metrics")]
struct Args {
    #[arg(
        long,
        env = "HALOGEN_URL",
        default_value = "http://192.168.50.177:8731"
    )]
    halogen_url: String,
    /// Halogen API key, sent as a Bearer token. Needed when Halogen requires a key.
    #[arg(long, env = "HALOGEN_API_KEY", hide_env_values = true)]
    halogen_api_key: Option<String>,
    /// JSON array of backends with name, url and optional id, api_key, metrics_timeout_s and health_timeout_s.
    #[arg(long, env = "HALOGEN_BACKENDS", hide_env_values = true)]
    halogen_backends: Option<String>,
    /// Seconds between /metrics scrapes on each backend.
    #[arg(long, env = "HALOGEN_METRICS_INTERVAL_S", default_value_t = ScrapeIntervals::DEFAULT.metrics_s)]
    halogen_metrics_interval_s: NonZeroU32,
    /// Seconds between /health scrapes on each backend.
    #[arg(long, env = "HALOGEN_HEALTH_INTERVAL_S", default_value_t = ScrapeIntervals::DEFAULT.health_s)]
    halogen_health_interval_s: NonZeroU32,
    #[arg(long, env = "HALOGEN_DASHBOARD_LISTEN", default_value = "0.0.0.0:8790")]
    listen: SocketAddr,
    #[arg(
        long,
        env = "HALOGEN_DASHBOARD_DB",
        default_value = "./data/halogen-dashboard.sqlite",
        global = true
    )]
    db: PathBuf,
    #[command(subcommand)]
    command: Option<Command>,
}
#[derive(Subcommand)]
enum Command {
    Seed {
        #[arg(long, default_value_t = 30)]
        days: u32,
        #[arg(long, default_value_t = 42)]
        seed: u64,
    },
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    let args = Args::parse();
    if let Some(Command::Seed { days, seed }) = args.command {
        let start = std::time::Instant::now();
        halogen_dashboard::seed::seed(&args.db, days, seed)?;
        println!(
            "Seeded {days} days in {:.2}s at {}",
            start.elapsed().as_secs_f64(),
            args.db.display()
        );
        return Ok(());
    }
    let backends = args.halogen_backends.as_deref().filter(|s| !s.trim().is_empty())
        .map(serde_json::from_str)
        .transpose()
        .map_err(|e| anyhow::anyhow!("Invalid HALOGEN_BACKENDS JSON at line {}, column {}: expected an array of objects with name, url and optional id, api_key and positive integers metrics_timeout_s and health_timeout_s", e.line(), e.column()))?;
    let intervals = ScrapeIntervals {
        metrics_s: args.halogen_metrics_interval_s,
        health_s: args.halogen_health_interval_s,
    };
    let listener = tokio::net::TcpListener::bind(args.listen).await?;
    tracing::info!(listen=%args.listen, metrics_interval_s=%intervals.metrics_s, health_interval_s=%intervals.health_s, "Collector listening");
    if let Some(backends) = backends {
        return halogen_dashboard::collector::serve_backends_with_intervals(
            listener, &args.db, intervals, backends,
        )
        .await;
    }
    let app = halogen_dashboard::collector::App::with_intervals(&args.db, intervals)?;
    halogen_dashboard::collector::serve(
        listener,
        app,
        &args.halogen_url,
        args.halogen_api_key.as_deref(),
    )
    .await
}
