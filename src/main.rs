use std::path::{Path, PathBuf};

use anyhow::Result;
use clap::{Parser, Subcommand};
use tracing_subscriber::EnvFilter;

use dbchunk::engine;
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
        #[arg(long, default_value_t = 1024)]
        channel_capacity: usize,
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

fn write_report_stub(
    report: Option<&Path>,
    outcome: &engine::JobOutcome,
    plan_hash: &str,
) -> Result<()> {
    let Some(report_path) = report else {
        return Ok(());
    };
    let summary = serde_json::json!({
        "job_id": outcome.job_id.to_string(),
        "plan_hash": plan_hash,
        "diffs": outcome.progress.diffs_total,
        "done": outcome.progress.done,
        "skipped": outcome.progress.skipped,
        "failed": outcome.progress.failed,
    });
    std::fs::write(report_path, serde_json::to_vec_pretty(&summary)?)?;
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
            write_report_stub(report.as_deref(), &outcome, &plan.plan_hash())?;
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
            channel_capacity,
        } => {
            let plan = engine::load_plan(&config)?;
            let output = output.unwrap_or_else(|| PathBuf::from("diffs.jsonl"));
            let outcome =
                engine::run_resume(&checkpoint, &config, &output, channel_capacity).await?;
            write_report_stub(report.as_deref(), &outcome, &plan.plan_hash())?;
            println!("{}", outcome.progress.diffs_total);
        }
        Commands::Mcp { .. } => anyhow::bail!("mcp is not implemented yet"),
    }
    Ok(())
}
