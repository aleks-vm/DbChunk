mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use arrow_array::RecordBatch;
use async_trait::async_trait;
use dbchunk::checkpoint::Checkpoint;
use dbchunk::diff::{DiffType, KeyValue, Severity};
use dbchunk::engine;
use dbchunk::plan::{Mode, PartitionStrategy};
use dbchunk::source::postgres::{PgOptions, PgSource};
use dbchunk::source::{ColumnRef, Dialect, KeyRange, Source, SourceError, TableMeta, TableRef};
use dbchunk::worker::partitioner::Partitioner;
use dbchunk::worker::scheduler::{run_scheduler, DiffItem, JobContext, Progress};
use futures::stream::BoxStream;
use futures::StreamExt;
use tokio::sync::{mpsc, Mutex};
use uuid::Uuid;

use common::{base_plan, database_url, key, pg_arc, pg_source, value_cols};

static TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn run_scheduler_collect(
    ctx: Arc<JobContext>,
    cp: Checkpoint,
) -> (Vec<dbchunk::diff::DiffRecord>, Progress, Checkpoint) {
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
    let progress_out = run_scheduler(ctx, cp_arc.clone(), None, progress.clone(), tx, 0)
        .await
        .expect("scheduler");
    let diffs = consumer.await.expect("consumer");
    let cp_out = cp_arc.lock().await.clone();
    (diffs, progress_out, cp_out)
}

// 1. No index on the key: warning + ETA.
#[tokio::test]
async fn no_index_warns_and_eta_is_recalculated() {
    let _guard = TEST_LOCK.lock().await;
    common::ensure_fixtures().await;
    let plan = base_plan("t1", "t2");
    let prepared = engine::prepare(&plan).await.unwrap();
    assert!(
        prepared
            .warnings
            .iter()
            .any(|w| w.contains("no index") && w.contains("source")),
        "warnings: {:?}",
        prepared.warnings
    );
    assert!(
        prepared
            .warnings
            .iter()
            .any(|w| w.contains("no index") && w.contains("target")),
        "warnings: {:?}",
        prepared.warnings
    );
    // ETA is recalculated from completed partitions.
    let mut progress = Progress::new(4);
    progress.started_at = Some(chrono::Utc::now() - chrono::Duration::seconds(2));
    progress.done = 1;
    let eta = progress.eta_seconds().expect("eta");
    assert!(eta > 0.0 && eta <= 10.0, "eta={eta}");
    progress.done = 4;
    assert!(progress.eta_seconds().is_none());
}

// 2. String keys with different collations are merged in binary order.
#[tokio::test]
async fn string_keys_binary_collation_match() {
    let _guard = TEST_LOCK.lock().await;
    common::ensure_fixtures().await;
    let mut plan = base_plan("coll_a", "coll_b");
    plan.key = vec!["k".into()];
    plan.columns = dbchunk::plan::Columns::List(vec!["v".into()]);
    let prepared = engine::prepare(&plan).await.unwrap();
    let partitions = vec![dbchunk::plan::Partition::inclusive(
        0,
        KeyValue::String("A".into()),
        KeyValue::String("z".into()),
    )];
    let ctx = Arc::new(JobContext::new(
        Uuid::new_v4(),
        "test-hash".into(),
        prepared.source,
        prepared.target,
        prepared.source_table,
        prepared.target_table,
        prepared.key,
        prepared.compare_columns,
        Mode::Strict,
        Default::default(),
        1000,
        1,
        10000,
    ));
    let cp = Checkpoint::new(Uuid::new_v4(), "test-hash", &partitions);
    let (diffs, progress, _) = run_scheduler_collect(ctx, cp).await;
    assert!(diffs.is_empty(), "unexpected diffs: {diffs:?}");
    assert_eq!(progress.done, 1);
    // The source minmax itself must use binary ordering.
    let src = pg_source().await;
    let (min, max) = src
        .minmax(&TableRef::new("coll_a", None), &["k".to_string()])
        .await
        .unwrap();
    assert_eq!(min, KeyValue::String("A".into()));
    assert_eq!(max, KeyValue::String("z".into()));
}

// 3. Duplicate key group larger than max_group_size -> warning.
#[tokio::test]
async fn duplicate_group_over_max_group_size_warns() {
    let _guard = TEST_LOCK.lock().await;
    common::ensure_fixtures().await;
    let mut plan = base_plan("t3", "t4");
    plan.max_group_size = 1;
    let prepared = engine::prepare(&plan).await.unwrap();
    let partitions = vec![dbchunk::plan::Partition::inclusive(
        0,
        KeyValue::Int(1),
        KeyValue::Int(6),
    )];
    let ctx = Arc::new(JobContext::new(
        Uuid::new_v4(),
        "test-hash".into(),
        prepared.source,
        prepared.target,
        prepared.source_table,
        prepared.target_table,
        plan.key,
        vec!["v".into()],
        Mode::Strict,
        Default::default(),
        1000,
        1,
        plan.max_group_size,
    ));
    let cp = Checkpoint::new(Uuid::new_v4(), "test-hash", &partitions);
    let (diffs, progress, _) = run_scheduler_collect(ctx, cp).await;
    assert_eq!(progress.done, 1);
    assert_eq!(diffs.len(), 1, "diffs: {diffs:?}");
    assert_eq!(diffs[0].diff_type, DiffType::DuplicateMismatch);
    assert_eq!(diffs[0].severity, Severity::Warning);
    assert!(diffs[0].explanation.contains("max_group_size"));
}

// 4. NULL in key -> configuration error with hint; allow_null_key permits it.
#[tokio::test]
async fn null_in_key_is_config_error_with_hint() {
    let _guard = TEST_LOCK.lock().await;
    common::ensure_fixtures().await;
    let plan = base_plan("null_keys", "null_keys");
    let err = match engine::prepare(&plan).await {
        Ok(_) => panic!("expected NULL key error"),
        Err(e) => e.to_string(),
    };
    assert!(err.contains("NULL"), "err: {err}");
    assert!(err.contains("allow_null_key"), "err: {err}");
    let mut allowed = plan.clone();
    allowed.allow_null_key = true;
    let prepared = engine::prepare(&allowed).await.unwrap();
    assert_eq!(prepared.key, key());
}

// 5. Different column types between tables -> type_mismatch diff record.
#[tokio::test]
async fn different_column_types_report_type_mismatch() {
    let _guard = TEST_LOCK.lock().await;
    common::ensure_fixtures().await;
    let plan = base_plan("typ_a", "typ_b");
    let prepared = engine::prepare(&plan).await.unwrap();
    let partitions = vec![dbchunk::plan::Partition::inclusive(
        0,
        KeyValue::Int(1),
        KeyValue::Int(2),
    )];
    let ctx = Arc::new(JobContext::new(
        Uuid::new_v4(),
        "test-hash".into(),
        prepared.source,
        prepared.target,
        prepared.source_table,
        prepared.target_table,
        plan.key,
        vec!["v".into()],
        Mode::Strict,
        Default::default(),
        1000,
        1,
        10000,
    ));
    let cp = Checkpoint::new(Uuid::new_v4(), "test-hash", &partitions);
    let (diffs, _, _) = run_scheduler_collect(ctx, cp).await;
    // key 1: "10" coerces to int 10 -> equal; key 2: "abc" cannot coerce.
    assert_eq!(diffs.len(), 1, "diffs: {diffs:?}");
    assert_eq!(diffs[0].diff_type, DiffType::TypeMismatch);
    assert_eq!(diffs[0].key, vec![KeyValue::Int(2)]);
    assert_eq!(diffs[0].column.as_deref(), Some("v"));
}

struct FlakySource {
    inner: Arc<PgSource>,
    fail_from: i64,
    fail_times: usize,
    attempts: Arc<AtomicUsize>,
}

#[async_trait]
impl Source for FlakySource {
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
                    let n = self.attempts.fetch_add(1, Ordering::SeqCst);
                    if n < self.fail_times {
                        return Err(SourceError::Config("injected connection reset".to_string()));
                    }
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
    ) -> Result<BoxStream<'static, Result<RecordBatch, SourceError>>, SourceError> {
        self.inner
            .stream_range(table, range, key, cols, batch_size)
            .await
    }

    fn sql_dialect(&self) -> Dialect {
        Dialect::Postgres
    }
}

// 6a. Transient connection failure -> retried and succeeds.
#[tokio::test]
async fn transient_connection_failure_is_retried() {
    let _guard = TEST_LOCK.lock().await;
    let pg = pg_source().await;
    let partitions = Partitioner::plan(
        &pg,
        &pg,
        &TableRef::new("t1", None),
        &TableRef::new("t2", None),
        &key(),
        PartitionStrategy::Auto,
        4,
        &[],
    )
    .await
    .unwrap();
    let KeyValue::Int(fail_from) = partitions[0].from else {
        panic!("expected int");
    };
    let attempts = Arc::new(AtomicUsize::new(0));
    let flaky = Arc::new(FlakySource {
        inner: Arc::new(pg_source().await),
        fail_from,
        fail_times: 2,
        attempts: attempts.clone(),
    });
    let target = pg_arc().await;
    let mut ctx = JobContext::new(
        Uuid::new_v4(),
        "test-hash".into(),
        flaky,
        target,
        TableRef::new("t1", None),
        TableRef::new("t2", None),
        key(),
        value_cols(),
        Mode::Strict,
        Default::default(),
        1000,
        2,
        10000,
    );
    ctx.retries = 3;
    ctx.backoff_base = Duration::from_millis(1);
    let cp = Checkpoint::new(Uuid::new_v4(), "test-hash", &partitions);
    let (diffs, progress, _) = run_scheduler_collect(Arc::new(ctx), cp).await;
    assert_eq!(progress.failed, 0);
    assert_eq!(progress.done, 4, "warnings: {:?}", progress.warnings);
    assert_eq!(diffs.len(), 102);
    assert_eq!(attempts.load(Ordering::SeqCst), 3); // initial + 2 retries
}

// 6b. Permanent failure stops after 3 retries and isolates the partition.
#[tokio::test]
async fn permanent_failure_retries_three_times_then_fails() {
    let _guard = TEST_LOCK.lock().await;
    let pg = pg_source().await;
    let partitions = Partitioner::plan(
        &pg,
        &pg,
        &TableRef::new("t1", None),
        &TableRef::new("t2", None),
        &key(),
        PartitionStrategy::Auto,
        4,
        &[],
    )
    .await
    .unwrap();
    let KeyValue::Int(fail_from) = partitions[0].from else {
        panic!("expected int");
    };
    let attempts = Arc::new(AtomicUsize::new(0));
    let flaky = Arc::new(FlakySource {
        inner: Arc::new(pg_source().await),
        fail_from,
        fail_times: usize::MAX,
        attempts: attempts.clone(),
    });
    let target = pg_arc().await;
    let mut ctx = JobContext::new(
        Uuid::new_v4(),
        "test-hash".into(),
        flaky,
        target,
        TableRef::new("t1", None),
        TableRef::new("t2", None),
        key(),
        value_cols(),
        Mode::Strict,
        Default::default(),
        1000,
        2,
        10000,
    );
    ctx.retries = 3;
    ctx.backoff_base = Duration::from_millis(1);
    let cp = Checkpoint::new(Uuid::new_v4(), "test-hash", &partitions);
    let (_, progress, _) = run_scheduler_collect(Arc::new(ctx), cp).await;
    assert_eq!(progress.failed, 1);
    assert_eq!(progress.done, 3);
    assert_eq!(attempts.load(Ordering::SeqCst), 4); // initial + 3 retries
}

// 7. statement_timeout: configurable, default 0 for cursors, 30s aggregate timeout.
#[tokio::test]
async fn statement_timeout_is_configurable() {
    let _guard = TEST_LOCK.lock().await;
    common::ensure_fixtures().await;
    let yaml = r#"
source: { dsn: "postgres://x", table: t1 }
target: { dsn: "postgres://x", table: t2 }
key: [id]
"#;
    let plan: dbchunk::plan::Plan = serde_yaml::from_str(yaml).unwrap();
    assert_eq!(plan.statement_timeout_ms, None);
    assert_eq!(plan.aggregate_timeout_ms, 30_000);

    let default_src = PgSource::new(&database_url()).await.unwrap();
    assert_eq!(default_src.statement_timeout().await.unwrap(), "0");
    let timed_src = PgSource::new_with_options(
        &database_url(),
        PgOptions {
            statement_timeout_ms: 1234,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(timed_src.statement_timeout().await.unwrap(), "1234ms");
}

// 8. Cursor unsupported -> LIMIT/OFFSET fallback yields all rows.
#[tokio::test]
async fn cursor_fallback_uses_limit_offset() {
    let _guard = TEST_LOCK.lock().await;
    common::ensure_fixtures().await;
    let src = PgSource::new_with_options(
        &database_url(),
        PgOptions {
            cursor_fallback: true,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(!src.cursor_supported());
    let stream = src
        .stream_range(
            &TableRef::new("t1", None),
            None,
            &key(),
            &value_cols(),
            1000,
        )
        .await
        .unwrap();
    let batches: Vec<_> = stream.collect().await;
    assert_eq!(batches.len(), 10);
    let mut total = 0;
    for b in &batches {
        let b = b.as_ref().unwrap();
        assert_eq!(b.num_rows(), 1000);
        total += b.num_rows();
    }
    assert_eq!(total, 10000);
}

struct NoHashSource {
    inner: Arc<PgSource>,
}

#[async_trait]
impl Source for NoHashSource {
    async fn metadata(&self, table: &TableRef) -> Result<TableMeta, SourceError> {
        self.inner.metadata(table).await
    }

    async fn count(
        &self,
        table: &TableRef,
        range: Option<&KeyRange>,
        key: &[ColumnRef],
    ) -> Result<u64, SourceError> {
        self.inner.count(table, range, key).await
    }

    async fn minmax(
        &self,
        table: &TableRef,
        key: &[ColumnRef],
    ) -> Result<(KeyValue, KeyValue), SourceError> {
        self.inner.minmax(table, key).await
    }

    async fn hash(
        &self,
        _table: &TableRef,
        _range: Option<&KeyRange>,
        _key: &[ColumnRef],
        _cols: &[ColumnRef],
    ) -> Result<u128, SourceError> {
        Err(SourceError::HashUnsupported("hash disabled in test".into()))
    }

    async fn stream_range(
        &self,
        table: &TableRef,
        range: Option<&KeyRange>,
        key: &[ColumnRef],
        cols: &[ColumnRef],
        batch_size: usize,
    ) -> Result<BoxStream<'static, Result<RecordBatch, SourceError>>, SourceError> {
        self.inner
            .stream_range(table, range, key, cols, batch_size)
            .await
    }

    fn sql_dialect(&self) -> Dialect {
        Dialect::Postgres
    }
}

// 9. Hash function unavailable -> partition runs strict with warning.
#[tokio::test]
async fn hash_unavailable_falls_back_to_strict_with_warning() {
    let _guard = TEST_LOCK.lock().await;
    let pg = pg_source().await;
    let partitions = Partitioner::plan(
        &pg,
        &pg,
        &TableRef::new("t1", None),
        &TableRef::new("t2", None),
        &key(),
        PartitionStrategy::Auto,
        4,
        &[],
    )
    .await
    .unwrap();
    let nohash = Arc::new(NoHashSource {
        inner: Arc::new(pg_source().await),
    });
    let target = pg_arc().await;
    let ctx = Arc::new(JobContext::new(
        Uuid::new_v4(),
        "test-hash".into(),
        nohash,
        target,
        TableRef::new("t1", None),
        TableRef::new("t2", None),
        key(),
        value_cols(),
        Mode::Fast,
        Default::default(),
        1000,
        2,
        10000,
    ));
    let cp = Checkpoint::new(Uuid::new_v4(), "test-hash", &partitions);
    let (diffs, progress, _) = run_scheduler_collect(ctx, cp).await;
    assert_eq!(diffs.len(), 102);
    assert_eq!(progress.done, 4);
    assert_eq!(progress.skipped, 0);
    assert!(
        progress
            .warnings
            .iter()
            .any(|w| w.contains("hash unsupported") && w.contains("strict")),
        "warnings: {:?}",
        progress.warnings
    );
}

// 10. REPEATABLE READ snapshot per stream + cross-DB warning in prepare.
#[tokio::test]
async fn concurrent_write_snapshot_is_consistent_and_warns() {
    let _guard = TEST_LOCK.lock().await;
    common::ensure_fixtures().await;
    let pool = sqlx::PgPool::connect(&database_url()).await.unwrap();
    sqlx::raw_sql(
        "DROP TABLE IF EXISTS snap_test; \
         CREATE TABLE snap_test (id integer NOT NULL, v text); \
         INSERT INTO snap_test SELECT g, 'old_' || g FROM generate_series(1, 5000) AS g;",
    )
    .execute(&pool)
    .await
    .unwrap();

    let src = PgSource::from_pool(pool.clone());
    let mut stream = src
        .stream_range(
            &TableRef::new("snap_test", None),
            None,
            &key(),
            &["v".to_string()],
            1000,
        )
        .await
        .unwrap();
    let first = stream.next().await.unwrap().unwrap();
    assert_eq!(first.num_rows(), 1000);
    // Concurrent writer updates rows that have not been streamed yet.
    sqlx::raw_sql("UPDATE snap_test SET v = 'new' WHERE id >= 4000")
        .execute(&pool)
        .await
        .unwrap();
    let mut last_batch = None;
    while let Some(b) = stream.next().await {
        last_batch = Some(b.unwrap());
    }
    let last_batch = last_batch.unwrap();
    let last_v =
        dbchunk::arrow_util::value_at(last_batch.column(1), last_batch.num_rows() - 1).unwrap();
    // The snapshot predates the concurrent UPDATE.
    assert_eq!(last_v, dbchunk::diff::Value::String("old_5000".to_string()));

    // Cross-database warning: DSN strings differ even though they point at
    // the same server.
    let mut plan = base_plan("t1", "t2");
    plan.target =
        dbchunk::plan::SourceSpec::new(database_url().replace("localhost", "127.0.0.1"), "t2");
    let prepared = engine::prepare(&plan).await.unwrap();
    assert!(
        prepared
            .warnings
            .iter()
            .any(|w| w.contains("cross-database") && w.contains("snapshot")),
        "warnings: {:?}",
        prepared.warnings
    );
    sqlx::raw_sql("DROP TABLE snap_test")
        .execute(&pool)
        .await
        .unwrap();
}
