//! Partition scheduler with bounded parallelism, checkpoints and progress
//! aggregation (Phases 8-10).

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use futures::stream::{self, StreamExt};
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot, Mutex, Semaphore};
use tracing::{error, warn};

use crate::checkpoint::{Checkpoint, PartitionStatus};
use crate::diff::{DiffRecord, DiffType};
use crate::plan::{Mode, Partition, Tolerance};
use crate::source::{KeyRange, Source, SourceError, TableRef};
use crate::worker::hash_filter::{check as hash_check, HashResult};
use crate::worker::merge_join::{merge_join, MergeJoinConfig, MergeStats};
use crate::worker::partitioner::partition_range;

/// Messages sent from workers to the diff consumer. `Flush` acts as a barrier:
/// the consumer flushes its output before acknowledging, so checkpoints are
/// never marked done before all of their diff records are durable on disk.
pub enum DiffItem {
    Diff(Result<DiffRecord, SourceError>),
    Flush(oneshot::Sender<()>),
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct Progress {
    #[serde(default)]
    pub job_id: Option<uuid::Uuid>,
    #[serde(default)]
    pub plan_hash: Option<String>,
    pub total: usize,
    pub done: usize,
    pub failed: usize,
    pub skipped: usize,
    pub in_progress: usize,
    pub pending: usize,
    pub rows_left: u64,
    pub rows_right: u64,
    pub diffs_total: u64,
    #[serde(default)]
    pub matched_rows: u64,
    pub diffs_by_type: BTreeMap<String, u64>,
    pub diffs_by_column: BTreeMap<String, u64>,
    pub diff_by_partition: BTreeMap<u32, u64>,
    pub failed_partitions: Vec<u32>,
    pub skipped_partitions: Vec<u32>,
    pub warnings: Vec<String>,
    pub started_at: Option<DateTime<Utc>>,
    pub finished_at: Option<DateTime<Utc>>,
}

impl Progress {
    pub fn new(total: usize) -> Self {
        Self {
            total,
            pending: total,
            started_at: Some(Utc::now()),
            ..Default::default()
        }
    }

    pub fn from_checkpoint(cp: &Checkpoint) -> Self {
        let mut p = Self::new(cp.partitions.len());
        p.job_id = Some(cp.job_id);
        p.plan_hash = Some(cp.plan_hash.clone());
        p.pending = 0;
        for state in &cp.partitions {
            match state.status {
                PartitionStatus::Done => {
                    p.done += 1;
                    p.matched_rows += state.matched;
                    if state.diffs > 0 {
                        p.diffs_total += state.diffs;
                        p.diff_by_partition.insert(state.id, state.diffs);
                    }
                }
                PartitionStatus::Skipped => {
                    p.skipped += 1;
                    p.skipped_partitions.push(state.id);
                }
                PartitionStatus::Failed => {
                    p.failed += 1;
                    p.failed_partitions.push(state.id);
                }
                PartitionStatus::Pending | PartitionStatus::InProgress => p.pending += 1,
            }
        }
        p
    }

    pub fn record_diff(&mut self, rec: &DiffRecord) {
        self.diffs_total += 1;
        *self
            .diffs_by_type
            .entry(rec.diff_type.to_string())
            .or_insert(0) += 1;
        if let Some(col) = &rec.column {
            *self.diffs_by_column.entry(col.clone()).or_insert(0) += 1;
        }
        *self.diff_by_partition.entry(rec.partition_id).or_insert(0) += 1;
    }

    pub fn add_warning(&mut self, warning: impl Into<String>) {
        self.warnings.push(warning.into());
    }

    pub fn elapsed_seconds(&self) -> Option<f64> {
        let start = self.started_at?;
        let end = self.finished_at.unwrap_or_else(Utc::now);
        Some((end - start).num_milliseconds() as f64 / 1000.0)
    }

    /// Rough ETA based on completed (done + skipped + failed) partitions.
    pub fn eta_seconds(&self) -> Option<f64> {
        let completed = self.done + self.skipped + self.failed;
        if completed == 0 || completed >= self.total {
            return None;
        }
        let elapsed = self.elapsed_seconds()?;
        if elapsed <= 0.0 {
            return None;
        }
        Some(elapsed / completed as f64 * (self.total - completed) as f64)
    }
}

pub struct JobContext {
    pub job_id: uuid::Uuid,
    pub plan_hash: String,
    pub source: Arc<dyn Source>,
    pub target: Arc<dyn Source>,
    pub source_table: TableRef,
    pub target_table: TableRef,
    pub key_columns: Vec<String>,
    pub compare_columns: Vec<String>,
    pub mode: Mode,
    pub tolerance: Tolerance,
    pub batch_size: usize,
    pub parallelism: usize,
    pub max_group_size: usize,
    pub retries: usize,
    pub backoff_base: Duration,
    /// Cooperative cancellation flag shared with callers (MCP/UI cancel_job).
    pub cancel: Arc<std::sync::atomic::AtomicBool>,
}

impl JobContext {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        job_id: uuid::Uuid,
        plan_hash: String,
        source: Arc<dyn Source>,
        target: Arc<dyn Source>,
        source_table: TableRef,
        target_table: TableRef,
        key_columns: Vec<String>,
        compare_columns: Vec<String>,
        mode: Mode,
        tolerance: Tolerance,
        batch_size: usize,
        parallelism: usize,
        max_group_size: usize,
    ) -> Self {
        Self {
            job_id,
            plan_hash,
            source,
            target,
            source_table,
            target_table,
            key_columns,
            compare_columns,
            mode,
            tolerance,
            batch_size,
            parallelism,
            max_group_size,
            retries: 3,
            backoff_base: Duration::from_millis(100),
            cancel: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        }
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancel.load(Ordering::Relaxed)
    }
}

async fn persist_checkpoint(
    checkpoint: &Arc<Mutex<Checkpoint>>,
    path: Option<&PathBuf>,
) -> Result<(), SourceError> {
    let guard = checkpoint.lock().await;
    if let Some(path) = path {
        Checkpoint::write_atomic(path, &guard)
            .map_err(|e| SourceError::Io(format!("write checkpoint: {e}")))?;
    }
    Ok(())
}

struct AttemptResult {
    diffs: u64,
    matched_rows: u64,
    rows_left: u64,
    rows_right: u64,
    last_key: Option<crate::diff::KeyValue>,
}

async fn run_merge_attempt(
    ctx: &JobContext,
    partition: &Partition,
    range: &KeyRange,
    progress: &Arc<Mutex<Progress>>,
    diff_tx: &mpsc::Sender<DiffItem>,
    row_counter: &Arc<AtomicU64>,
) -> Result<AttemptResult, SourceError> {
    let rows_left = ctx
        .source
        .count(&ctx.source_table, Some(range), &ctx.key_columns)
        .await?;
    let rows_right = ctx
        .target
        .count(&ctx.target_table, Some(range), &ctx.key_columns)
        .await?;

    let left = ctx
        .source
        .stream_range(
            &ctx.source_table,
            Some(range),
            &ctx.key_columns,
            &ctx.compare_columns,
            ctx.batch_size,
        )
        .await?;
    let right = ctx
        .target
        .stream_range(
            &ctx.target_table,
            Some(range),
            &ctx.key_columns,
            &ctx.compare_columns,
            ctx.batch_size,
        )
        .await?;

    let mut cfg = MergeJoinConfig::new(
        partition.id,
        ctx.key_columns.clone(),
        ctx.compare_columns.clone(),
        ctx.tolerance.clone(),
    );
    cfg.max_group_size = ctx.max_group_size;
    cfg.start_row_index = row_counter.load(Ordering::Relaxed);
    let stats = Arc::new(MergeStats::default());
    cfg.stats = Some(stats.clone());
    let mut diffs = merge_join(left, right, cfg);

    let mut emitted: u64 = 0;
    let mut last_key = None;
    while let Some(item) = diffs.next().await {
        if ctx.is_cancelled() {
            return Err(SourceError::Cancelled);
        }
        let mut rec = item?;
        rec.row_index = row_counter.fetch_add(1, Ordering::Relaxed);
        last_key = rec.key.last().cloned();
        {
            let mut p = progress.lock().await;
            p.record_diff(&rec);
        }
        emitted += 1;
        if diff_tx.send(DiffItem::Diff(Ok(rec))).await.is_err() {
            return Err(SourceError::Config("diff consumer closed".to_string()));
        }
    }
    Ok(AttemptResult {
        diffs: emitted,
        matched_rows: stats.matched_rows(),
        rows_left,
        rows_right,
        last_key,
    })
}

async fn process_partition(
    ctx: Arc<JobContext>,
    partition: Partition,
    checkpoint: Arc<Mutex<Checkpoint>>,
    checkpoint_path: Option<PathBuf>,
    progress: Arc<Mutex<Progress>>,
    diff_tx: mpsc::Sender<DiffItem>,
    row_counter: Arc<AtomicU64>,
) {
    if ctx.is_cancelled() {
        return;
    }
    {
        let mut cp = checkpoint.lock().await;
        cp.mark_in_progress(partition.id);
        drop(cp);
        if let Err(e) = persist_checkpoint(&checkpoint, checkpoint_path.as_ref()).await {
            warn!(partition = partition.id, error = %e, "failed to persist in_progress checkpoint");
        }
        let mut p = progress.lock().await;
        p.in_progress += 1;
        p.pending = p.pending.saturating_sub(1);
    }

    let range = partition_range(&partition);

    if ctx.mode == Mode::Fast {
        match hash_check(
            ctx.source.as_ref(),
            ctx.target.as_ref(),
            &ctx.source_table,
            &ctx.target_table,
            Some(&range),
            &ctx.key_columns,
            &ctx.compare_columns,
        )
        .await
        {
            Ok(HashResult::Match) => {
                {
                    let mut cp = checkpoint.lock().await;
                    cp.mark_skipped(partition.id);
                }
                let _ = persist_checkpoint(&checkpoint, checkpoint_path.as_ref()).await;
                let mut p = progress.lock().await;
                p.skipped += 1;
                p.in_progress = p.in_progress.saturating_sub(1);
                p.skipped_partitions.push(partition.id);
                return;
            }
            Ok(HashResult::Mismatch) => {}
            Ok(HashResult::Unsupported(reason)) => {
                warn!(partition = partition.id, reason = %reason, "hash unsupported; falling back to strict for partition");
                let mut p = progress.lock().await;
                p.add_warning(format!(
                    "partition {}: hash unsupported ({reason}); compared in strict mode",
                    partition.id
                ));
            }
            Err(e) => {
                fail_partition(
                    &partition,
                    &checkpoint,
                    checkpoint_path.as_ref(),
                    &progress,
                    format!("hash filter error: {e}"),
                )
                .await;
                return;
            }
        }
    }

    let mut attempt = 0usize;
    loop {
        match run_merge_attempt(&ctx, &partition, &range, &progress, &diff_tx, &row_counter).await {
            Ok(result) => {
                // Barrier: wait until every diff of this partition is flushed
                // to disk before recording the partition as done.
                let (ack_tx, ack_rx) = oneshot::channel();
                if diff_tx.send(DiffItem::Flush(ack_tx)).await.is_err() || ack_rx.await.is_err() {
                    fail_partition(
                        &partition,
                        &checkpoint,
                        checkpoint_path.as_ref(),
                        &progress,
                        "diff consumer closed before flush".to_string(),
                    )
                    .await;
                    return;
                }
                {
                    let mut cp = checkpoint.lock().await;
                    cp.mark_done_full(
                        partition.id,
                        result.diffs,
                        result.matched_rows,
                        result.last_key.clone(),
                    );
                }
                let _ = persist_checkpoint(&checkpoint, checkpoint_path.as_ref()).await;
                let mut p = progress.lock().await;
                p.done += 1;
                p.in_progress = p.in_progress.saturating_sub(1);
                p.matched_rows += result.matched_rows;
                p.rows_left += result.rows_left;
                p.rows_right += result.rows_right;
                return;
            }
            Err(SourceError::Cancelled) => {
                return;
            }
            Err(e) => {
                // Retry only if nothing has been emitted yet (avoid duplicate diffs).
                let emitted_for_partition = progress
                    .lock()
                    .await
                    .diff_by_partition
                    .get(&partition.id)
                    .copied()
                    .unwrap_or(0);
                if attempt < ctx.retries && emitted_for_partition == 0 {
                    attempt += 1;
                    let delay = ctx.backoff_base * 2u32.pow((attempt - 1) as u32);
                    warn!(
                        partition = partition.id,
                        attempt,
                        error = %e,
                        "partition attempt failed; retrying"
                    );
                    tokio::time::sleep(delay).await;
                    continue;
                }
                error!(partition = partition.id, error = %e, "partition failed");
                fail_partition(
                    &partition,
                    &checkpoint,
                    checkpoint_path.as_ref(),
                    &progress,
                    e.to_string(),
                )
                .await;
                return;
            }
        }
    }
}

async fn fail_partition(
    partition: &Partition,
    checkpoint: &Arc<Mutex<Checkpoint>>,
    checkpoint_path: Option<&PathBuf>,
    progress: &Arc<Mutex<Progress>>,
    error: String,
) {
    {
        let mut cp = checkpoint.lock().await;
        cp.mark_failed(partition.id, error.clone());
    }
    let _ = persist_checkpoint(checkpoint, checkpoint_path).await;
    let mut p = progress.lock().await;
    p.failed += 1;
    p.in_progress = p.in_progress.saturating_sub(1);
    p.failed_partitions.push(partition.id);
    p.add_warning(format!("partition {} failed: {error}", partition.id));
}

/// Run all pending / in-progress partitions from the checkpoint, limited by
/// `ctx.parallelism`, writing diffs into `diff_tx` (bounded channel provides
/// backpressure). Returns the final progress snapshot.
#[allow(clippy::too_many_arguments)]
pub async fn run_scheduler(
    ctx: Arc<JobContext>,
    checkpoint: Arc<Mutex<Checkpoint>>,
    checkpoint_path: Option<PathBuf>,
    progress: Arc<Mutex<Progress>>,
    diff_tx: mpsc::Sender<DiffItem>,
    start_row_index: u64,
) -> Result<Progress, SourceError> {
    {
        let mut p = progress.lock().await;
        p.job_id = Some(ctx.job_id);
        p.plan_hash = Some(ctx.plan_hash.clone());
    }

    let runnable: Vec<Partition> = {
        let cp = checkpoint.lock().await;
        cp.partitions
            .iter()
            .filter(|p| {
                matches!(
                    p.status,
                    PartitionStatus::Pending | PartitionStatus::InProgress
                )
            })
            .map(|p| Partition {
                id: p.id,
                from: p.from.clone(),
                to: p.to.clone(),
                inclusive_to: p.inclusive_to,
            })
            .collect()
    };

    let row_counter = Arc::new(AtomicU64::new(start_row_index));
    let parallelism = ctx.parallelism.max(1);
    let semaphore = Arc::new(Semaphore::new(parallelism));
    let checkpoint_path = Arc::new(checkpoint_path);

    stream::iter(runnable)
        .for_each_concurrent(parallelism, |partition| {
            let ctx = ctx.clone();
            let checkpoint = checkpoint.clone();
            let checkpoint_path = checkpoint_path.clone();
            let progress = progress.clone();
            let diff_tx = diff_tx.clone();
            let row_counter = row_counter.clone();
            let semaphore = semaphore.clone();
            async move {
                let _permit = match semaphore.acquire_owned().await {
                    Ok(p) => p,
                    Err(_) => return,
                };
                process_partition(
                    ctx,
                    partition,
                    checkpoint,
                    checkpoint_path.as_ref().clone(),
                    progress,
                    diff_tx,
                    row_counter,
                )
                .await;
            }
        })
        .await;

    let mut p = progress.lock().await;
    p.finished_at = Some(Utc::now());
    Ok(p.clone())
}

/// Aggregate diff type buckets into plain names for reports.
pub fn diff_type_count(progress: &Progress, diff_type: DiffType) -> u64 {
    progress
        .diffs_by_type
        .get(&diff_type.to_string())
        .copied()
        .unwrap_or(0)
}
