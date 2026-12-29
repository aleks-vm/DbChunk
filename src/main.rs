use std::path::PathBuf;

use anyhow::Result;
use clap::{Parser, Subcommand};
use tracing_subscriber::EnvFilter;

#[derive(Parser, Debug)]
#[command(
    name = "dbchunk",
    version,
    about = "Deterministic streaming data comparator"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Compare two tables and write diff records to JSONL
    Compare {
        #[arg(long)]
        config: PathBuf,
        #[arg(long)]
        output: Option<PathBuf>,
        #[arg(long)]
        report: Option<PathBuf>,
        #[arg(long)]
        checkpoint_dir: Option<PathBuf>,
    },
    /// Only compute COUNT + aggregate hash for the whole table
    Precheck {
        #[arg(long)]
        config: PathBuf,
    },
    /// Resume an interrupted job from a checkpoint
    Resume {
        #[arg(long)]
        checkpoint: PathBuf,
        #[arg(long)]
        config: PathBuf,
        #[arg(long)]
        output: Option<PathBuf>,
        #[arg(long)]
        report: Option<PathBuf>,
    },
    /// Run the MCP server
    Mcp {
        #[arg(long, default_value_t = 8765)]
        port: u16,
    },
}

/// JSON logs in release builds (prod), pretty human-readable logs in debug (dev).
pub fn init_tracing() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let json = std::env::var("DBCHUNK_LOG_FORMAT")
        .map(|v| v.eq_ignore_ascii_case("json"))
        .unwrap_or(!cfg!(debug_assertions));
    let builder = tracing_subscriber::fmt().with_env_filter(filter);
    if json {
        builder.json().init();
    } else {
        builder.pretty().init();
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    init_tracing();
    let cli = Cli::parse();
    match cli.command {
        Commands::Compare { .. } => anyhow::bail!("compare is not implemented yet"),
        Commands::Precheck { .. } => anyhow::bail!("precheck is not implemented yet"),
        Commands::Resume { .. } => anyhow::bail!("resume is not implemented yet"),
        Commands::Mcp { .. } => anyhow::bail!("mcp is not implemented yet"),
    }
}
