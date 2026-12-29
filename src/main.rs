use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use futures::StreamExt;
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

use dbchunk::diff::DiffRecord;
use dbchunk::output::jsonl;
use dbchunk::plan::{Columns, Plan};
use dbchunk::source::postgres::PgSource;
use dbchunk::source::{Source, TableRef};
use dbchunk::worker::merge_join::{merge_join, MergeJoinConfig};

#[derive(Parser, Debug)]
#[command(name = "dbchunk", version, about = "Deterministic streaming data comparator")]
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

pub fn load_plan(path: &Path) -> Result<Plan> {
    let text = std::fs::read_to_string(path).with_context(|| format!("read plan {}", path.display()))?;
    let plan: Plan = serde_yaml::from_str(&text).with_context(|| format!("parse plan {}", path.display()))?;
    plan.validate().map_err(anyhow::Error::msg)?;
    Ok(plan)
}

fn resolve_compare_columns(plan: &Plan, source_cols: &[String], target_cols: &[String]) -> Result<Vec<String>> {
    let cols = match &plan.columns {
        Columns::All => plan.resolve_columns(source_cols),
        Columns::List(list) => list.clone(),
    };
    for c in &cols {
        if !source_cols.contains(c) {
            anyhow::bail!("column {c:?} not found in source table");
        }
        if !target_cols.contains(c) {
            anyhow::bail!("column {c:?} not found in target table");
        }
    }
    Ok(cols)
}

async fn run_compare(
    config: &Path,
    output: &Path,
    report: Option<&Path>,
    _checkpoint_dir: Option<&Path>,
) -> Result<()> {
    let plan = load_plan(config)?;
    let src = PgSource::new(plan.source.dsn()).await?;
    let tgt = PgSource::new(plan.target.dsn()).await?;
    let src_table = TableRef::new(plan.source.table.clone(), plan.source.schema.clone());
    let tgt_table = TableRef::new(plan.target.table.clone(), plan.target.schema.clone());
    let src_meta = src.metadata(&src_table).await?;
    let tgt_meta = tgt.metadata(&tgt_table).await?;

    for k in &plan.key {
        if !src_meta.has_column(k) {
            anyhow::bail!("key column {k:?} not found in source table");
        }
        if !tgt_meta.has_column(k) {
            anyhow::bail!("key column {k:?} not found in target table");
        }
    }
    let compare_cols = resolve_compare_columns(&plan, &src_meta.column_names(), &tgt_meta.column_names())?;
    if plan.mode != dbchunk::plan::Mode::Strict {
        warn!(mode = %plan.mode, "non-strict mode requested; strict single-partition path is used for now");
    }

    let left = src
        .stream_range(&src_table, None, &plan.key, &compare_cols, plan.batch_size)
        .await?;
    let right = tgt
        .stream_range(&tgt_table, None, &plan.key, &compare_cols, plan.batch_size)
        .await?;

    let mut cfg = MergeJoinConfig::new(0, plan.key.clone(), compare_cols, plan.tolerances.clone());
    cfg.max_group_size = plan.max_group_size;
    let mut diffs = merge_join(left, right, cfg);

    let mut writer = jsonl::Writer::new(output)?;
    let mut count: u64 = 0;
    while let Some(item) = diffs.next().await {
        let rec: DiffRecord = item?;
        writer.write_record(&rec)?;
        count += 1;
    }
    writer.flush()?;
    info!(diffs = count, output = %output.display(), "compare finished");

    if let Some(report_path) = report {
        // Report generation is implemented in Phase 12; write a JSON stub for now.
        let summary = serde_json::json!({ "diffs": count });
        std::fs::write(report_path, serde_json::to_vec_pretty(&summary)?)?;
    }
    println!("{count}");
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
        } => {
            let output = output.unwrap_or_else(|| PathBuf::from("diffs.jsonl"));
            run_compare(&config, &output, report.as_deref(), checkpoint_dir.as_deref()).await?;
        }
        Commands::Precheck { .. } => anyhow::bail!("precheck is not implemented yet"),
        Commands::Resume { .. } => anyhow::bail!("resume is not implemented yet"),
        Commands::Mcp { .. } => anyhow::bail!("mcp is not implemented yet"),
    }
    Ok(())
}
