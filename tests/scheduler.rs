mod common;

use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use dbchunk::checkpoint::{Checkpoint, PartitionStatus};
use dbchunk::diff::{DiffRecord, KeyValue};
use dbchunk::plan::{Mode, Partition, PartitionStrategy, Tolerance};
use dbchunk::source::postgres::PgSource;
use dbchunk::source::{ColumnRef, Dialect, KeyRange, Source, SourceError, TableMeta, TableRef};
use dbchunk::worker::hash_filter::{precheck, HashResult};
use dbchunk::worker::partitioner::Partitioner;
use dbchunk::worker::scheduler::{run_scheduler, DiffItem, JobContext, Progress};
use tokio::sync::{mpsc, Mutex};
use uuid::Uuid;

use common::{key, pg_arc, value_cols};

static TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn make_ctx(
    source: Arc<dyn Source>,
    target: Arc<dyn Source>,
    source_table: &str,
    target_table: &str,
    mode: Mode,
    parallelism: usize,
) -> Arc<JobContext> {
    Arc::new(JobContext::new(
        Uuid::new_v4(),
        "test-hash".to_string(),
        source,
        target,
        TableRef::new(source_table, None),
        TableRef::new(target_table, None),
        key(),
        value_cols(),
        mode,
        Tolerance::default(),
        1000,
        parallelism,
        10000,
    ))
}

async fn run_scheduler_collect(
    ctx: Arc<JobContext>,
    cp: Checkpoint,
    cp_path: Option<std::path::PathBuf>,
) -> (Vec<DiffRecord>, Progress, Checkpoint) {
    let total = cp.partitions.len();
    let cp_arc = Arc::new(Mutex::new(cp));
    let progress = Arc::new(Mutex::new(Progress::new(total)));
    let (tx, mut rx) = mpsc::channel::<DiffItem>(64);
    let consumer = tokio::spawn(async move {
        let mut diffs = Vec::new();
        while let Some(item) = rx.recv().await {
            match item {
                DiffItem::Diff(Ok(rec)) => diffs.push(rec),
                DiffItem::Diff(Err(e)) => panic!("diff error: {e}"),
                DiffItem::Flush(ack) => {
                    let _ = ack.send(());
                }
            }
        }
        diffs
    });
    let progress_out = run_scheduler(ctx, cp_arc.clone(), cp_path, progress.clone(), tx, 0)
        .await
        .expect("scheduler");
    let diffs = consumer.await.expect("consumer");
    let cp_out = cp_arc.lock().await.clone();
    (diffs, progress_out, cp_out)
}

async fn plan_partitions(src: &PgSource, src_table: &str, tgt_table: &str) -> Vec<Partition> {
    Partitioner::plan(
        src,
        src,
        &TableRef::new(src_table, None),
        &TableRef::new(tgt_table, None),
        &key(),
        PartitionStrategy::Auto,
        4,
        &[],
    )
    .await
    .expect("partitions")
}

fn signatures(diffs: &[DiffRecord]) -> Vec<String> {
    let mut v: Vec<String> = diffs
        .iter()
        .map(|d| {
            format!(
                "{}|{:?}|{:?}|{}|{}|{:?}|{:?}",
                d.partition_id, d.key, d.column, d.diff_type, d.severity, d.left, d.right
            )
        })
        .collect();
    v.sort();
    v
}

#[tokio::test]
async fn four_partitions_parallelism_2_and_1() {
    let _guard = TEST_LOCK.lock().await;
    let pg = pg_arc().await;
    let pg_plain = common::pg_source().await;
    let partitions = plan_partitions(&pg_plain, "t1", "t2").await;
    assert_eq!(partitions.len(), 4);
    let cp = Checkpoint::new(Uuid::new_v4(), "test-hash", &partitions);

    let ctx2 = make_ctx(pg.clone(), pg.clone(), "t1", "t2", Mode::Strict, 2);
    let (diffs2, prog2, _) = run_scheduler_collect(ctx2, cp.clone(), None).await;
    assert_eq!(prog2.total, 4);
    assert_eq!(prog2.done, 4);
    assert_eq!(prog2.failed, 0);
    assert_eq!(diffs2.len(), 102);

    let ctx1 = make_ctx(pg.clone(), pg.clone(), "t1", "t2", Mode::Strict, 1);
    let (diffs1, prog1, _) = run_scheduler_collect(ctx1, cp, None).await;
    assert_eq!(prog1.done, 4);
    assert_eq!(diffs1.len(), 102);
    assert_eq!(signatures(&diffs1), signatures(&diffs2));
    // Unique row_index across all emitted diffs.
    let mut idx: Vec<u64> = diffs1.iter().map(|d| d.row_index).collect();
    idx.sort();
    idx.dedup();
    assert_eq!(idx.len(), 102);
}

struct FailingSource {
    inner: Arc<PgSource>,
    fail_from: i64,
}

#[async_trait]
impl Source for FailingSource {
    async fn metadata(&self, table: &TableRef) -> Result<TableMeta, SourceError> {
        self.inner.metadata(table).await
    }

    async fn count(
        &self,
        table: &TableRef,
        range: Option<&KeyRange>,
        key: &[ColumnRef],
    ) -> Result<u64, SourceError> {
        if let Some(r) = range {
            if let Some(KeyValue::Int(v)) = &r.from {
                if *v == self.fail_from {
                    return Err(SourceError::Config("injected partition failure".into()));
                }
            }
        }
        self.inner.count(table, range, key).await
    }

    async fn minmax(
        &self,
        table: &TableRef,
        key: &[ColumnRef],
    ) -> Result<(KeyValue, KeyValue), SourceError> {
        self.inner.minmax(table, key).await
    }

    async fn quantiles(
        &self,
        table: &TableRef,
        key: &[ColumnRef],
        buckets: usize,
    ) -> Result<Vec<KeyValue>, SourceError> {
        self.inner.quantiles(table, key, buckets).await
    }

    async fn hash(
        &self,
        table: &TableRef,
        range: Option<&KeyRange>,
        key: &[ColumnRef],
        cols: &[ColumnRef],
    ) -> Result<u128, SourceError> {
        self.inner.hash(table, range, key, cols).await
    }

    async fn stream_range(
        &self,
        table: &TableRef,
        range: Option<&KeyRange>,
        key: &[ColumnRef],
        cols: &[ColumnRef],
        batch_size: usize,
    ) -> Result<
        futures::stream::BoxStream<'static, Result<arrow_array::RecordBatch, SourceError>>,
        SourceError,
    > {
        self.inner
            .stream_range(table, range, key, cols, batch_size)
            .await
    }

    fn sql_dialect(&self) -> Dialect {
        Dialect::Postgres
    }
}

#[tokio::test]
async fn one_failed_partition_does_not_stop_others() {
    let _guard = TEST_LOCK.lock().await;
    let pg_plain = common::pg_source().await;
    let partitions = plan_partitions(&pg_plain, "t1", "t2").await;
    assert_eq!(partitions.len(), 4);
    // Find the partition that starts at the boundary used for failure injection.
    let failing_partition = partitions[2].from.clone();
    let KeyValue::Int(fail_from) = failing_partition else {
        panic!("expected int key");
    };

    let failing = Arc::new(FailingSource {
        inner: Arc::new(common::pg_source().await),
        fail_from,
    });
    let target = pg_arc().await;
    let mut ctx = JobContext::new(
        Uuid::new_v4(),
        "test-hash".to_string(),
        failing,
        target,
        TableRef::new("t1", None),
        TableRef::new("t2", None),
        key(),
        value_cols(),
        Mode::Strict,
        Tolerance::default(),
        1000,
        2,
        10000,
    );
    ctx.retries = 0;
    ctx.backoff_base = Duration::from_millis(1);
    let cp = Checkpoint::new(Uuid::new_v4(), "test-hash", &partitions);
    let (diffs, progress, cp_out) = run_scheduler_collect(Arc::new(ctx), cp, None).await;
    assert_eq!(progress.failed, 1);
    assert_eq!(progress.done, 3);
    assert_eq!(progress.failed_partitions, vec![2]);
    let state = cp_out.partition(2).unwrap();
    assert_eq!(state.status, PartitionStatus::Failed);
    assert!(state.error.is_some());
    // Remaining partitions still produced their diffs (102 - 25 from partition 2).
    assert_eq!(diffs.len(), 77);
    assert!(diffs.iter().all(|d| d.partition_id != 2));
}

#[tokio::test]
async fn fast_skips_identical_partitions() {
    let _guard = TEST_LOCK.lock().await;
    let pg = pg_arc().await;
    let pg_plain = common::pg_source().await;
    let partitions = plan_partitions(&pg_plain, "t1", "t_ident").await;
    assert_eq!(partitions.len(), 4);
    let ctx = make_ctx(pg.clone(), pg.clone(), "t1", "t_ident", Mode::Fast, 2);
    let cp = Checkpoint::new(Uuid::new_v4(), "test-hash", &partitions);
    let (diffs, progress, cp_out) = run_scheduler_collect(ctx, cp, None).await;
    assert!(diffs.is_empty());
    assert_eq!(progress.skipped, 4);
    assert_eq!(progress.done, 0);
    assert_eq!(progress.skipped_partitions.len(), 4);
    assert!(cp_out
        .partitions
        .iter()
        .all(|p| p.status == PartitionStatus::Skipped));
}

#[tokio::test]
async fn fast_on_mismatched_partitions_matches_strict() {
    let _guard = TEST_LOCK.lock().await;
    let pg = pg_arc().await;
    let pg_plain = common::pg_source().await;
    let partitions = plan_partitions(&pg_plain, "t1", "t2").await;
    let cp = Checkpoint::new(Uuid::new_v4(), "test-hash", &partitions);

    let ctx_strict = make_ctx(pg.clone(), pg.clone(), "t1", "t2", Mode::Strict, 2);
    let (strict_diffs, _, _) = run_scheduler_collect(ctx_strict, cp.clone(), None).await;

    let ctx_fast = make_ctx(pg.clone(), pg.clone(), "t1", "t2", Mode::Fast, 2);
    let (fast_diffs, fast_progress, _) = run_scheduler_collect(ctx_fast, cp, None).await;

    assert_eq!(strict_diffs.len(), 102);
    assert_eq!(fast_diffs.len(), 102);
    assert_eq!(signatures(&fast_diffs), signatures(&strict_diffs));
    assert_eq!(fast_progress.done, 4);
}

#[tokio::test]
async fn precheck_identical_is_fast_match() {
    let _guard = TEST_LOCK.lock().await;
    let src = pg_arc().await;
    let tgt = pg_arc().await;
    let t1 = TableRef::new("t1", None);
    let t_ident = TableRef::new("t_ident", None);
    let start = Instant::now();
    let res = precheck(
        src.as_ref(),
        tgt.as_ref(),
        &t1,
        &t_ident,
        &key(),
        &value_cols(),
    )
    .await
    .unwrap();
    let elapsed = start.elapsed();
    assert_eq!(res, HashResult::Match);
    assert!(
        elapsed <= Duration::from_secs(1),
        "precheck took {elapsed:?}"
    );
}

#[tokio::test]
async fn precheck_detects_100_differences() {
    let _guard = TEST_LOCK.lock().await;
    let src = pg_arc().await;
    let tgt = pg_arc().await;
    let t1 = TableRef::new("t1", None);
    let t2 = TableRef::new("t2", None);
    let res = precheck(src.as_ref(), tgt.as_ref(), &t1, &t2, &key(), &value_cols())
        .await
        .unwrap();
    assert_eq!(res, HashResult::Mismatch);
}
