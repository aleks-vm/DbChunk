use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use tokio::sync::{mpsc, Mutex};
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;
use uuid::Uuid;

use dbchunk::checkpoint::{Checkpoint, PartitionStatus};
use dbchunk::diff::DiffRecord;
use dbchunk::output::jsonl;
use dbchunk::plan::{Columns, Mode, Plan};
use dbchunk::source::postgres::PgSource;
use dbchunk::source::{ColumnRef, Source, TableRef};
use dbchunk::worker::hash_filter::{self, HashResult};
use dbchunk::worker::partitioner::Partitioner;
use dbchunk::worker::scheduler::{run_scheduler, JobContext, Progress};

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

pub fn load_plan(path: &Path) -> Result<Plan> {
    let text =
        std::fs::read_to_string(path).with_context(|| format!("read plan {}", path.display()))?;
    let plan: Plan =
        serde_yaml::from_str(&text).with_context(|| format!("parse plan {}", path.display()))?;
    plan.validate().map_err(anyhow::Error::msg)?;
    Ok(plan)
}

struct Prepared {
    source: Arc<dyn Source>,
    target: Arc<dyn Source>,
    source_table: TableRef,
    target_table: TableRef,
    key: Vec<ColumnRef>,
    compare_columns: Vec<String>,
}

fn resolve_compare_columns(
    plan: &Plan,
    source_cols: &[String],
    target_cols: &[String],
) -> Result<Vec<String>> {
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

async fn prepare(plan: &Plan) -> Result<Prepared> {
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
    let compare_columns =
        resolve_compare_columns(plan, &src_meta.column_names(), &tgt_meta.column_names())?;
    Ok(Prepared {
        source: Arc::new(src),
        target: Arc::new(tgt),
        source_table: src_table,
        target_table: tgt_table,
        key: plan.key.clone(),
        compare_columns,
    })
}

fn spawn_jsonl_writer(
    path: PathBuf,
    append: bool,
    mut rx: mpsc::Receiver<Result<DiffRecord, dbchunk::source::SourceError>>,
) -> tokio::task::JoinHandle<Result<u64>> {
    tokio::spawn(async move {
        let mut writer = if append {
            jsonl::Writer::append(&path)?
        } else {
            jsonl::Writer::new(&path)?
        };
        let mut n = 0u64;
        while let Some(item) = rx.recv().await {
            let rec = item?;
            writer.write_record(&rec)?;
            n += 1;
        }
        writer.flush()?;
        Ok(n)
    })
}

/// On resume, drop diff records belonging to partitions that are not finished
/// so a restarted partition never duplicates already-written records.
fn filter_resume_output(path: &Path, checkpoint: &Checkpoint) -> Result<u64> {
    if !path.exists() {
        return Ok(0);
    }
    let done: BTreeSet<u32> = checkpoint
        .partitions
        .iter()
        .filter(|p| p.status == PartitionStatus::Done)
        .map(|p| p.id)
        .collect();
    let content = std::fs::read_to_string(path)?;
    let mut kept = String::new();
    let mut max_row_index: Option<u64> = None;
    for line in content.lines() {
        if line.trim().is_empty() {
            continue;
        }
        let rec: DiffRecord = serde_json::from_str(line)?;
        if done.contains(&rec.partition_id) {
            max_row_index = Some(max_row_index.map_or(rec.row_index, |m| m.max(rec.row_index)));
            kept.push_str(line);
            kept.push('\n');
        }
    }
    std::fs::write(path, kept)?;
    Ok(max_row_index.map_or(0, |m| m + 1))
}

fn checkpoint_path(dir: Option<&Path>) -> Option<PathBuf> {
    dir.map(|d| d.join("checkpoint.json"))
}

#[allow(clippy::too_many_arguments)]
async fn run_with_plan(
    plan: Plan,
    prepared: Prepared,
    output: &Path,
    report: Option<&Path>,
    cp_path: Option<PathBuf>,
    channel_capacity: usize,
    resume: Option<Checkpoint>,
) -> Result<()> {
    let partitions = match &resume {
        Some(cp) => cp.from_partitions(),
        None => {
            Partitioner::plan(
                prepared.source.as_ref(),
                prepared.target.as_ref(),
                &prepared.source_table,
                &prepared.target_table,
                &prepared.key,
                plan.partitioning.strategy,
                plan.partitioning.count,
                &plan.partitioning.boundaries,
            )
            .await?
        }
    };

    let job_id = resume
        .as_ref()
        .map(|c| c.job_id)
        .unwrap_or_else(Uuid::new_v4);
    let plan_hash = plan.plan_hash();
    let checkpoint = match resume {
        Some(cp) => {
            if cp.plan_hash != plan_hash {
                anyhow::bail!(
                    "checkpoint plan_hash {} does not match current plan {}",
                    cp.plan_hash,
                    plan_hash
                );
            }
            cp
        }
        None => Checkpoint::new(job_id, plan_hash, &partitions),
    };

    let append = cp_path.is_some() && output.exists() && output.metadata()?.len() > 0;
    let start_row_index = if append {
        filter_resume_output(output, &checkpoint)?
    } else {
        0
    };

    if let Some(path) = &cp_path {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        Checkpoint::write_atomic(path, &checkpoint)?;
    }

    let progress = Arc::new(Mutex::new(if append {
        Progress::from_checkpoint(&checkpoint)
    } else {
        Progress::new(checkpoint.partitions.len())
    }));
    let checkpoint = Arc::new(Mutex::new(checkpoint));

    let ctx = Arc::new(JobContext::new(
        job_id,
        plan.plan_hash(),
        prepared.source.clone(),
        prepared.target.clone(),
        prepared.source_table.clone(),
        prepared.target_table.clone(),
        prepared.key.clone(),
        prepared.compare_columns.clone(),
        plan.mode,
        plan.tolerances.clone(),
        plan.batch_size,
        plan.parallelism,
        plan.max_group_size,
    ));

    let (tx, rx) = mpsc::channel(channel_capacity.max(1));
    let writer = spawn_jsonl_writer(output.to_path_buf(), append, rx);
    let result = run_scheduler(
        ctx,
        checkpoint.clone(),
        cp_path.clone(),
        progress.clone(),
        tx,
        start_row_index,
    )
    .await?;
    let joined = writer.await;
    let written = joined??;
    let final_progress = progress.lock().await.clone();
    info!(
        job_id = %job_id,
        diffs = result.diffs_total,
        written,
        done = final_progress.done,
        skipped = final_progress.skipped,
        failed = final_progress.failed,
        "compare finished"
    );

    if let Some(report_path) = report {
        let summary = serde_json::json!({
            "job_id": job_id.to_string(),
            "plan_hash": plan.plan_hash(),
            "diffs": result.diffs_total,
            "done": final_progress.done,
            "skipped": final_progress.skipped,
            "failed": final_progress.failed,
        });
        std::fs::write(report_path, serde_json::to_vec_pretty(&summary)?)?;
    }
    println!("{}", result.diffs_total);
    Ok(())
}

async fn run_compare(
    config: &Path,
    output: &Path,
    report: Option<&Path>,
    checkpoint_dir: Option<&Path>,
    channel_capacity: usize,
) -> Result<()> {
    let plan = load_plan(config)?;
    if plan.mode == Mode::Precheck {
        return run_precheck(&plan).await;
    }
    let prepared = prepare(&plan).await?;
    let cp_path = checkpoint_path(checkpoint_dir);
    run_with_plan(
        plan,
        prepared,
        output,
        report,
        cp_path,
        channel_capacity,
        None,
    )
    .await
}

async fn run_resume(
    checkpoint_file: &Path,
    config: &Path,
    output: &Path,
    report: Option<&Path>,
    channel_capacity: usize,
) -> Result<()> {
    let plan = load_plan(config)?;
    let cp = Checkpoint::read(checkpoint_file)
        .with_context(|| format!("read checkpoint {}", checkpoint_file.display()))?;
    let prepared = prepare(&plan).await?;
    run_with_plan(
        plan,
        prepared,
        output,
        report,
        Some(checkpoint_file.to_path_buf()),
        channel_capacity,
        Some(cp),
    )
    .await
}

async fn run_precheck(plan: &Plan) -> Result<()> {
    let prepared = prepare(plan).await?;
    let res = hash_filter::precheck(
        prepared.source.as_ref(),
        prepared.target.as_ref(),
        &prepared.source_table,
        &prepared.target_table,
        &prepared.key,
        &prepared.compare_columns,
    )
    .await?;
    let out = match &res {
        HashResult::Match => serde_json::json!({ "result": "match", "identical": true }),
        HashResult::Mismatch => serde_json::json!({ "result": "mismatch", "identical": false }),
        HashResult::Unsupported(reason) => {
            serde_json::json!({ "result": "unsupported", "identical": null, "reason": reason })
        }
    };
    println!("{}", serde_json::to_string(&out)?);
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
            let output = output.unwrap_or_else(|| PathBuf::from("diffs.jsonl"));
            run_compare(
                &config,
                &output,
                report.as_deref(),
                checkpoint_dir.as_deref(),
                channel_capacity,
            )
            .await?;
        }
        Commands::Precheck { config } => {
            let plan = load_plan(&config)?;
            run_precheck(&plan).await?;
        }
        Commands::Resume {
            checkpoint,
            config,
            output,
            report,
            channel_capacity,
        } => {
            warn!("resume mode");
            let output = output.unwrap_or_else(|| PathBuf::from("diffs.jsonl"));
            run_resume(
                &checkpoint,
                &config,
                &output,
                report.as_deref(),
                channel_capacity,
            )
            .await?;
        }
        Commands::Mcp { .. } => anyhow::bail!("mcp is not implemented yet"),
    }
    Ok(())
}
