use std::path::{Path, PathBuf};

use anyhow::Result;
use clap::{Parser, Subcommand};
use tracing_subscriber::EnvFilter;

use dbchunk::engine;
use dbchunk::output::report::{Report, ReportFormat};
use dbchunk::plan::Mode;
use dbchunk::worker::hash_filter::HashResult;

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
        report_format: Option<String>,
        #[arg(long)]
        checkpoint_dir: Option<PathBuf>,
        #[arg(long, default_value_t = 1024)]
        channel_capacity: usize,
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
        #[arg(long)]
        report_format: Option<String>,
        #[arg(long, default_value_t = 1024)]
        channel_capacity: usize,
    },
    /// Run the MCP server (JSON-RPC over HTTP POST /mcp)
    Mcp {
        #[arg(long, default_value_t = 8765)]
        port: u16,
        #[arg(long, default_value = "127.0.0.1")]
        bind: std::net::IpAddr,
        /// YAML file with named connections (defaults to $DBCHUNK_MCP_CONNECTIONS)
        #[arg(long)]
        connections: Option<PathBuf>,
        /// Append JSONL audit records to this file (defaults to $DBCHUNK_MCP_AUDIT_LOG)
        #[arg(long)]
        audit_log: Option<PathBuf>,
        /// Maximum requests per client per minute; 0 disables rate limiting
        #[arg(long, default_value_t = 120)]
        rate_limit: u32,
    },
}

/// JSON logs in release builds (prod), pretty human-readable logs in debug (dev).
pub fn init_tracing() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let json = std::env::var("DBCHUNK_LOG_FORMAT")
        .map(|v| v.eq_ignore_ascii_case("json"))
        .unwrap_or(!cfg!(debug_assertions));
    let builder = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr);
    if json {
        builder.json().init();
    } else {
        builder.pretty().init();
    }
}

fn write_report(
    report: Option<&Path>,
    outcome: &engine::JobOutcome,
    explicit_format: Option<&str>,
) -> Result<()> {
    let Some(report_path) = report else {
        return Ok(());
    };
    let format = ReportFormat::resolve(report_path, explicit_format)?;
    let summary = Report::from_progress(&outcome.progress);
    summary.write_to(report_path, format)?;
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    init_tracing();
    let cli = Cli::parse();
    match cli.command {
        Commands::Compare {
            config,
            output,
            report,
            report_format,
            checkpoint_dir,
            channel_capacity,
        } => {
            let plan = engine::load_plan(&config)?;
            if plan.mode == Mode::Precheck {
                let res = engine::precheck_plan(&plan).await?;
                let out = match &res {
                    HashResult::Match => {
                        serde_json::json!({ "result": "match", "identical": true })
                    }
                    HashResult::Mismatch => {
                        serde_json::json!({ "result": "mismatch", "identical": false })
                    }
                    HashResult::Unsupported(reason) => serde_json::json!({
                        "result": "unsupported", "identical": null, "reason": reason
                    }),
                };
                println!("{}", serde_json::to_string(&out)?);
                return Ok(());
            }
            let output = output.unwrap_or_else(|| PathBuf::from("diffs.jsonl"));
            let outcome = engine::run_compare(
                &config,
                &output,
                checkpoint_dir.as_deref(),
                channel_capacity,
            )
            .await?
            .expect("non-precheck compare returns outcome");
            write_report(report.as_deref(), &outcome, report_format.as_deref())?;
            println!("{}", outcome.progress.diffs_total);
        }
        Commands::Precheck { config } => {
            let plan = engine::load_plan(&config)?;
            let res = engine::precheck_plan(&plan).await?;
            let out = match &res {
                HashResult::Match => serde_json::json!({ "result": "match", "identical": true }),
                HashResult::Mismatch => {
                    serde_json::json!({ "result": "mismatch", "identical": false })
                }
                HashResult::Unsupported(reason) => serde_json::json!({
                    "result": "unsupported", "identical": null, "reason": reason
                }),
            };
            println!("{}", serde_json::to_string(&out)?);
        }
        Commands::Resume {
            checkpoint,
            config,
            output,
            report,
            report_format,
            channel_capacity,
        } => {
            let _plan = engine::load_plan(&config)?;
            let output = output.unwrap_or_else(|| PathBuf::from("diffs.jsonl"));
            let outcome =
                engine::run_resume(&checkpoint, &config, &output, channel_capacity).await?;
            write_report(report.as_deref(), &outcome, report_format.as_deref())?;
            println!("{}", outcome.progress.diffs_total);
        }
        Commands::Mcp {
            port,
            bind,
            connections,
            audit_log,
            rate_limit,
        } => {
            let connections = match connections {
                Some(path) => dbchunk::mcp::load_connections(&path)?,
                None => match std::env::var("DBCHUNK_MCP_CONNECTIONS") {
                    Ok(path) if !path.trim().is_empty() => {
                        dbchunk::mcp::load_connections(Path::new(&path))?
                    }
                    _ => Vec::new(),
                },
            };
            let audit_log = audit_log.or_else(|| {
                std::env::var("DBCHUNK_MCP_AUDIT_LOG")
                    .ok()
                    .filter(|s| !s.trim().is_empty())
                    .map(PathBuf::from)
            });
            let config = dbchunk::mcp::McpConfig {
                bind,
                port,
                connections,
                audit_log,
                rate_limit_per_min: rate_limit,
            };
            let server = dbchunk::mcp::serve(config).await?;
            eprintln!("dbchunk MCP server listening on {}", server.endpoint());
            server.wait().await;
        }
    }
    Ok(())
}
