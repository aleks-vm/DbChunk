//! Core job engine shared by the CLI, MCP server and UI.

use std::collections::BTreeSet;
use std::fs::File;
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use anyhow::{Context, Result};
use tokio::sync::{mpsc, Mutex};
use tracing::{info, warn};
use uuid::Uuid;

use crate::checkpoint::{Checkpoint, PartitionStatus};
use crate::diff::DiffRecord;
use crate::output::jsonl;
use crate::plan::{Columns, Mode, Plan};
use crate::source::mysql::{MysqlOptions, MysqlSource};
use crate::source::postgres::{PgOptions, PgSource};
use crate::source::{ColumnRef, Dialect, Source, SourceError, TableRef};
use crate::worker::hash_filter::{self, HashResult};
use crate::worker::partitioner::Partitioner;
use crate::worker::scheduler::{run_scheduler, DiffItem, JobContext, Progress};

pub fn load_plan(path: &Path) -> Result<Plan> {
    let text =
        std::fs::read_to_string(path).with_context(|| format!("read plan {}", path.display()))?;
    let plan: Plan =
        serde_yaml::from_str(&text).with_context(|| format!("parse plan {}", path.display()))?;
    plan.validate().map_err(anyhow::Error::msg)?;
    Ok(plan)
}

pub struct Prepared {
    pub source: Arc<dyn Source>,
    pub target: Arc<dyn Source>,
    pub source_table: TableRef,
    pub target_table: TableRef,
    pub key: Vec<ColumnRef>,
    pub compare_columns: Vec<String>,
    pub warnings: Vec<String>,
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

fn dsn_dialect(dsn: &str) -> Result<Dialect> {
    let scheme = dsn
        .split_once("://")
        .map(|(scheme, _)| scheme)
        .unwrap_or("")
        .to_ascii_lowercase();
    match scheme.as_str() {
        "postgres" | "postgresql" => Ok(Dialect::Postgres),
        "mysql" | "mariadb" => Ok(Dialect::MySql),
        "" => anyhow::bail!(
            "invalid DSN: missing scheme (supported: postgresql://, postgres://, mysql://, mariadb://)"
        ),
        other => anyhow::bail!(
            "unsupported DSN scheme {other:?} (supported: postgresql://, postgres://, mysql://, mariadb://)"
        ),
    }
}

async fn build_source(
    dsn: &str,
    pg_options: &PgOptions,
    mysql_options: &MysqlOptions,
) -> Result<Arc<dyn Source>> {
    match dsn_dialect(dsn)? {
        Dialect::Postgres => Ok(Arc::new(
            PgSource::new_with_options(dsn, pg_options.clone()).await?,
        )),
        Dialect::MySql => Ok(Arc::new(
            MysqlSource::new_with_options(dsn, mysql_options.clone()).await?,
        )),
        other => anyhow::bail!("unsupported source dialect {other:?}"),
    }
}

/// Connect to both endpoints, validate metadata and collect edge-case warnings.
pub async fn prepare(plan: &Plan) -> Result<Prepared> {
    let mut warnings = Vec::new();
    let force_cursor_fallback = std::env::var("DBCHUNK_FORCE_CURSOR_FALLBACK")
        .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(false);
    let statement_timeout_ms = plan.statement_timeout_ms.unwrap_or(0);
    let aggregate_timeout_ms = plan.aggregate_timeout_ms.max(1);
    let pg_options = PgOptions {
        statement_timeout_ms,
        aggregate_timeout_ms,
        cursor_fallback: force_cursor_fallback,
    };
    let mysql_options = MysqlOptions {
        statement_timeout_ms,
        aggregate_timeout_ms,
        cursor_fallback: force_cursor_fallback,
    };
    let src = build_source(plan.source.dsn(), &pg_options, &mysql_options).await?;
    let tgt = build_source(plan.target.dsn(), &pg_options, &mysql_options).await?;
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

    if !plan.allow_null_key {
        let src_nulls = src.null_key_count(&src_table, &plan.key).await?;
        if src_nulls > 0 {
            anyhow::bail!(
                "key column(s) {:?} contain {src_nulls} NULL value(s) in source table {:?}; \
                 key must not contain NULL. Clean the data or set allow_null_key: true to allow NULL keys",
                plan.key,
                plan.source.table
            );
        }
        let tgt_nulls = tgt.null_key_count(&tgt_table, &plan.key).await?;
        if tgt_nulls > 0 {
            anyhow::bail!(
                "key column(s) {:?} contain {tgt_nulls} NULL value(s) in target table {:?}; \
                 key must not contain NULL. Clean the data or set allow_null_key: true to allow NULL keys",
                plan.key,
                plan.target.table
            );
        }
    }

    if plan.allow_null_key {
        let msg = "allow_null_key is enabled: the pre-flight NULL-key check was skipped, but \
                   range predicates and SQL key ordering still exclude rows whose key contains NULL"
            .to_string();
        warn!("{msg}");
        warnings.push(msg);
    }

    if !src.cursor_supported() {
        let msg = format!(
            "source {:?}: streaming cursor is not supported by the configured driver mode; \
             falling back to LIMIT/OFFSET pagination (degraded performance)",
            plan.source.table
        );
        warn!("{msg}");
        warnings.push(msg);
    }
    if !tgt.cursor_supported() {
        let msg = format!(
            "target {:?}: streaming cursor is not supported by the configured driver mode; \
             falling back to LIMIT/OFFSET pagination (degraded performance)",
            plan.target.table
        );
        warn!("{msg}");
        warnings.push(msg);
    }

    if !src.has_index(&src_table, &plan.key).await.unwrap_or(true) {
        let msg = format!(
            "source table {:?}: no index on key column(s) {:?}; sorting will happen on disk \
             and ETA is recalculated from progress",
            plan.source.table, plan.key
        );
        warn!("{msg}");
        warnings.push(msg);
    }
    if !tgt.has_index(&tgt_table, &plan.key).await.unwrap_or(true) {
        let msg = format!(
            "target table {:?}: no index on key column(s) {:?}; sorting will happen on disk \
             and ETA is recalculated from progress",
            plan.target.table, plan.key
        );
        warn!("{msg}");
        warnings.push(msg);
    }

    if plan.source.dsn() != plan.target.dsn() {
        let msg = "cross-database comparison: each side is read in its own REPEATABLE READ \
                   snapshot per partition; concurrent writes between snapshots may appear as diffs"
            .to_string();
        warn!("{msg}");
        warnings.push(msg);
    }

    Ok(Prepared {
        source: src,
        target: tgt,
        source_table: src_table,
        target_table: tgt_table,
        key: plan.key.clone(),
        compare_columns,
        warnings,
    })
}

pub fn spawn_jsonl_writer(
    path: PathBuf,
    append: bool,
    mut rx: mpsc::Receiver<DiffItem>,
) -> tokio::task::JoinHandle<Result<u64>> {
    tokio::spawn(async move {
        let mut writer = if append {
            jsonl::Writer::append(&path)?
        } else {
            jsonl::Writer::new(&path)?
        };
        let mut n = 0u64;
        while let Some(item) = rx.recv().await {
            match item {
                DiffItem::Diff(Ok(rec)) => {
                    writer.write_record(&rec)?;
                    n += 1;
                }
                DiffItem::Diff(Err(e)) => {
                    writer.flush()?;
                    return Err(e.into());
                }
                DiffItem::Flush(ack) => {
                    writer.flush()?;
                    let _ = ack.send(());
                }
            }
        }
        writer.flush()?;
        Ok(n)
    })
}

static RESUME_TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

fn resume_temp_path(path: &Path) -> PathBuf {
    let counter = RESUME_TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    let file_name = path
        .file_name()
        .map(|n| n.to_string_lossy().to_string())
        .unwrap_or_else(|| "diffs.jsonl".to_string());
    let tmp_name = format!(".{file_name}.{pid}.{counter}.tmp");
    match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent.join(tmp_name),
        _ => PathBuf::from(tmp_name),
    }
}

fn trim_line_ending(line: &str) -> &str {
    line.trim_end_matches(['\r', '\n'])
}

/// On resume, drop diff records belonging to partitions that are not finished
/// so a restarted partition never duplicates already-written records.
/// Streams the file into a temporary file and atomically replaces the output.
/// Returns the next free `row_index`.
pub fn filter_resume_output(path: &Path, checkpoint: &Checkpoint) -> Result<u64> {
    if !path.exists() {
        return Ok(0);
    }
    let done: BTreeSet<u32> = checkpoint
        .partitions
        .iter()
        .filter(|p| p.status == PartitionStatus::Done)
        .map(|p| p.id)
        .collect();
    let tmp = resume_temp_path(path);
    let result: Result<u64> = (|| {
        let input =
            File::open(path).with_context(|| format!("open diff output {}", path.display()))?;
        let mut reader = BufReader::new(input);
        let output = File::create(&tmp)
            .with_context(|| format!("create temporary diff output {}", tmp.display()))?;
        let mut writer = BufWriter::new(output);
        let mut line = String::new();
        let mut max_row_index: Option<u64> = None;
        loop {
            line.clear();
            if reader.read_line(&mut line)? == 0 {
                break;
            }
            let text = trim_line_ending(&line);
            if text.trim().is_empty() {
                continue;
            }
            let rec: DiffRecord = serde_json::from_str(text)?;
            if done.contains(&rec.partition_id) {
                max_row_index = Some(max_row_index.map_or(rec.row_index, |m| m.max(rec.row_index)));
                writer.write_all(text.as_bytes())?;
                writer.write_all(b"\n")?;
            }
        }
        writer.flush()?;
        let output = writer
            .into_inner()
            .map_err(|err| std::io::Error::other(err.into_error()))?;
        output.sync_all()?;
        drop(output);
        if cfg!(windows) && path.exists() {
            let _ = std::fs::remove_file(path);
        }
        std::fs::rename(&tmp, path)?;
        Ok(max_row_index.map_or(0, |m| m + 1))
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    result
}

/// Rebuild diff breakdown counters from an existing JSONL output file using
/// constant memory (one line at a time). Malformed lines and I/O errors are
/// ignored, matching the previous lenient resume behavior.
fn rebuild_progress_diffs(path: &Path, progress: &mut Progress) {
    let Ok(file) = File::open(path) else {
        return;
    };
    let mut reader = BufReader::new(file);
    let mut line = String::new();
    loop {
        line.clear();
        match reader.read_line(&mut line) {
            Ok(0) | Err(_) => break,
            Ok(_) => {
                let text = trim_line_ending(&line);
                if text.trim().is_empty() {
                    continue;
                }
                if let Ok(rec) = serde_json::from_str::<DiffRecord>(text) {
                    progress.record_diff(&rec);
                }
            }
        }
    }
}

pub fn checkpoint_path(dir: Option<&Path>) -> Option<PathBuf> {
    dir.map(|d| d.join("checkpoint.json"))
}

pub struct JobOutcome {
    pub job_id: Uuid,
    pub progress: Progress,
    pub written: u64,
}

/// Shared handles for callers (MCP server / UI) that need live progress and
/// cooperative cancellation of a running job.
#[derive(Clone)]
pub struct JobRuntime {
    pub cancel: Arc<std::sync::atomic::AtomicBool>,
    pub progress: Arc<Mutex<Progress>>,
}

impl JobRuntime {
    pub fn new() -> Self {
        Self {
            cancel: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            progress: Arc::new(Mutex::new(Progress::default())),
        }
    }
}

impl Default for JobRuntime {
    fn default() -> Self {
        Self::new()
    }
}

/// Run (or resume) a comparison job writing diffs to `output`.
#[allow(clippy::too_many_arguments)]
pub async fn run_with_plan(
    plan: Plan,
    prepared: Prepared,
    output: &Path,
    cp_path: Option<PathBuf>,
    channel_capacity: usize,
    resume: Option<Checkpoint>,
) -> Result<JobOutcome> {
    run_with_plan_runtime(
        plan,
        prepared,
        output,
        cp_path,
        channel_capacity,
        resume,
        None,
    )
    .await
}

/// Same as [`run_with_plan`], optionally sharing progress/cancel handles with
/// an external controller.
#[allow(clippy::too_many_arguments)]
pub async fn run_with_plan_runtime(
    plan: Plan,
    prepared: Prepared,
    output: &Path,
    cp_path: Option<PathBuf>,
    channel_capacity: usize,
    resume: Option<Checkpoint>,
    runtime: Option<JobRuntime>,
) -> Result<JobOutcome> {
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
        None => Checkpoint::new(job_id, plan_hash.clone(), &partitions),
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

    let initial_progress = if append {
        let mut p = Progress::from_checkpoint(&checkpoint);
        // Rebuild the per-type/per-column diff breakdown from the retained
        // output of finished partitions (the checkpoint only stores counts).
        p.diffs_total = 0;
        p.diffs_by_type.clear();
        p.diffs_by_column.clear();
        p.diff_by_partition.clear();
        rebuild_progress_diffs(output, &mut p);
        p
    } else {
        Progress::new(checkpoint.partitions.len())
    };
    let progress = match &runtime {
        Some(rt) => {
            let mut p = rt.progress.lock().await;
            *p = initial_progress;
            drop(p);
            rt.progress.clone()
        }
        None => Arc::new(Mutex::new(initial_progress)),
    };
    {
        let mut p = progress.lock().await;
        p.job_id = Some(job_id);
        p.plan_hash = Some(plan_hash.clone());
        for warning in &prepared.warnings {
            p.add_warning(warning.clone());
        }
    }
    let checkpoint = Arc::new(Mutex::new(checkpoint));

    let mut ctx = JobContext::new(
        job_id,
        plan_hash.clone(),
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
    );
    if let Some(rt) = &runtime {
        ctx.cancel = rt.cancel.clone();
    }
    let ctx = Arc::new(ctx);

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
    .await;
    let joined = writer.await;
    let written = joined??;
    let scheduler_progress = result?;
    let final_progress = progress.lock().await.clone();
    info!(
        job_id = %job_id,
        diffs = scheduler_progress.diffs_total,
        written,
        done = final_progress.done,
        skipped = final_progress.skipped,
        failed = final_progress.failed,
        "compare finished"
    );
    Ok(JobOutcome {
        job_id,
        progress: final_progress,
        written,
    })
}

pub async fn precheck_plan(plan: &Plan) -> Result<HashResult> {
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
    Ok(res)
}

/// `compare` entry point: plan path, output path, optional checkpoint dir.
pub async fn run_compare(
    config: &Path,
    output: &Path,
    checkpoint_dir: Option<&Path>,
    channel_capacity: usize,
) -> Result<Option<JobOutcome>> {
    let plan = load_plan(config)?;
    if plan.mode == Mode::Precheck {
        return Ok(None);
    }
    let prepared = prepare(&plan).await?;
    let cp_path = checkpoint_path(checkpoint_dir);
    let outcome = run_with_plan(plan, prepared, output, cp_path, channel_capacity, None).await?;
    Ok(Some(outcome))
}

/// `resume` entry point.
pub async fn run_resume(
    checkpoint_file: &Path,
    config: &Path,
    output: &Path,
    channel_capacity: usize,
) -> Result<JobOutcome> {
    let plan = load_plan(config)?;
    let cp = Checkpoint::read(checkpoint_file)
        .with_context(|| format!("read checkpoint {}", checkpoint_file.display()))?;
    let prepared = prepare(&plan).await?;
    run_with_plan(
        plan,
        prepared,
        output,
        Some(checkpoint_file.to_path_buf()),
        channel_capacity,
        Some(cp),
    )
    .await
}

/// Remove stale records for unfinished partitions before resuming (helper for
/// callers that own the writer).
pub fn resume_row_index(output: &Path, checkpoint: &Checkpoint) -> Result<u64> {
    filter_resume_output(output, checkpoint)
}

#[allow(dead_code)]
fn _assert_source_error_used(_: SourceError) {}
