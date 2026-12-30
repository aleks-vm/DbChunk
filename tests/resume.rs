mod common;

use std::collections::BTreeSet;
use std::path::Path;
use std::time::Duration;

use dbchunk::checkpoint::{Checkpoint, PartitionStatus};
use dbchunk::diff::{DiffRecord, DiffType, KeyValue};
use dbchunk::engine;
use dbchunk::plan::{Columns, Mode, PartitionStrategy, Partitioning, Plan, SourceSpec, Tolerance};
use dbchunk::worker::scheduler::Progress;
use uuid::Uuid;

use common::database_url;

static TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
const TOTAL_ROWS: i64 = 300_000;

async fn ensure_big_tables() {
    common::ensure_fixtures().await;
    let pool = sqlx::PgPool::connect(&database_url()).await.unwrap();
    let exists: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM information_schema.tables \
         WHERE table_schema = current_schema() AND table_name = 'resume_big2')",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    if exists {
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM resume_big")
            .fetch_one(&pool)
            .await
            .unwrap();
        if count == TOTAL_ROWS {
            return;
        }
    }
    // Same 102 differences as t1/t2 on the first 10k rows, plus many identical rows.
    let ddl = format!(
        "DROP TABLE IF EXISTS resume_big; \
         DROP TABLE IF EXISTS resume_big2; \
         CREATE TABLE resume_big (id integer NOT NULL, name text, amount numeric(12, 2), f double precision); \
         INSERT INTO resume_big SELECT g, 'name_' || g, ((g % 1000)::numeric / 100), 1.0::double precision \
           FROM generate_series(1, {TOTAL_ROWS}) AS g; \
         CREATE TABLE resume_big2 AS SELECT * FROM resume_big; \
         UPDATE resume_big2 SET amount = amount + 0.01 WHERE id <= 10000 AND id % 100 = 0; \
         DELETE FROM resume_big2 WHERE id = 5; \
         INSERT INTO resume_big2 (id, name, amount, f) VALUES ({}, NULL, 100.0, 1.0); \
         UPDATE resume_big2 SET f = f + 1e-9 WHERE id = 7;",
        TOTAL_ROWS + 1
    );
    sqlx::raw_sql(&ddl).execute(&pool).await.unwrap();
}

fn big_plan() -> Plan {
    Plan {
        source: SourceSpec::new(database_url(), "resume_big"),
        target: SourceSpec::new(database_url(), "resume_big2"),
        key: vec!["id".into()],
        columns: Columns::All,
        mode: Mode::Strict,
        tolerances: Tolerance::default(),
        partitioning: Partitioning {
            strategy: PartitionStrategy::Auto,
            count: 8,
            boundaries: Vec::new(),
        },
        batch_size: 500,
        parallelism: 1,
        max_group_size: 10000,
        allow_null_key: false,
        statement_timeout_ms: None,
        aggregate_timeout_ms: 30_000,
    }
}

fn read_jsonl(path: &Path) -> Vec<DiffRecord> {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str::<DiffRecord>(l).unwrap())
        .collect()
}

#[tokio::test]
async fn kill_mid_run_then_resume_completes_without_duplicates() {
    let _guard = TEST_LOCK.lock().await;
    ensure_big_tables().await;
    let dir = tempfile::tempdir().unwrap();
    let output = dir.path().join("diffs.jsonl");
    let cp_path = dir.path().join("checkpoint.json");
    let plan = big_plan();

    let prepared = engine::prepare(&plan).await.unwrap();
    let handle = tokio::spawn({
        let plan = plan.clone();
        let output = output.clone();
        let cp_path = cp_path.clone();
        async move { engine::run_with_plan(plan, prepared, &output, Some(cp_path), 64, None).await }
    });

    let mut aborted_at_partial = false;
    let mut polls = 0u32;
    loop {
        tokio::time::sleep(Duration::from_millis(2)).await;
        polls += 1;
        if cp_path.exists() {
            // checkpoint.json must stay valid after every step.
            let chk = Checkpoint::read(&cp_path).expect("checkpoint must be valid JSON");
            // No temp files may linger.
            for entry in std::fs::read_dir(dir.path()).unwrap() {
                let name = entry.unwrap().file_name().to_string_lossy().to_string();
                assert!(!name.ends_with(".tmp"), "stale temp file {name}");
            }
            let done = chk
                .partitions
                .iter()
                .filter(|p| p.status == PartitionStatus::Done)
                .count();
            let total = chk.partitions.len();
            assert_eq!(total, 8);
            if done >= 1 && done < total {
                handle.abort();
                let _ = handle.await;
                aborted_at_partial = true;
                break;
            }
            if done == total {
                break;
            }
        }
        if polls > 20_000 {
            panic!("timeout waiting for checkpoint progress");
        }
    }
    assert!(
        aborted_at_partial,
        "run finished too fast to abort mid-way (polls={polls})"
    );

    let cp_mid = Checkpoint::read(&cp_path).unwrap();
    let done_before = cp_mid
        .partitions
        .iter()
        .filter(|p| p.status == PartitionStatus::Done)
        .count();
    assert!((1..8).contains(&done_before), "done={done_before}");
    let partial_records = read_jsonl(&output);

    // Resume from the checkpoint.
    let prepared = engine::prepare(&plan).await.unwrap();
    let outcome = engine::run_with_plan(
        plan.clone(),
        prepared,
        &output,
        Some(cp_path.clone()),
        64,
        Some(cp_mid),
    )
    .await
    .unwrap();
    assert_eq!(outcome.progress.done, 8);
    assert_eq!(outcome.progress.failed, 0);
    assert_eq!(outcome.progress.diffs_total, 102);
    let records = read_jsonl(&output);
    assert_eq!(records.len(), 102, "expected 102 diff records after resume");
    assert!(partial_records.len() <= records.len());
    let changed = records
        .iter()
        .filter(|r| r.diff_type == DiffType::Changed)
        .count();
    let missing_left = records
        .iter()
        .filter(|r| r.diff_type == DiffType::MissingLeft)
        .count();
    let missing_right = records
        .iter()
        .filter(|r| r.diff_type == DiffType::MissingRight)
        .count();
    assert_eq!(changed, 100);
    assert_eq!(missing_left, 1);
    assert_eq!(missing_right, 1);

    // No duplicate records or row indices.
    let mut row_indices = BTreeSet::new();
    for r in &records {
        assert!(
            row_indices.insert(r.row_index),
            "duplicate row_index {}",
            r.row_index
        );
    }
    let mut changed_keys = BTreeSet::new();
    for r in &records {
        if r.diff_type == DiffType::Changed {
            assert!(
                changed_keys.insert(r.key.clone()),
                "duplicate changed key {:?}",
                r.key
            );
        }
    }
    // Final checkpoint is valid and all partitions are done.
    let cp_final = Checkpoint::read(&cp_path).unwrap();
    assert!(cp_final
        .partitions
        .iter()
        .all(|p| p.status == PartitionStatus::Done));
    assert_eq!(cp_final.partitions.len(), 8);
}

#[tokio::test]
async fn filter_resume_output_keeps_only_done_partitions() {
    let dir = tempfile::tempdir().unwrap();
    let output = dir.path().join("diffs.jsonl");
    let mk = |partition: u32, row_index: u64| DiffRecord {
        partition_id: partition,
        key: vec![KeyValue::Int(row_index as i64)],
        column: Some("amount".into()),
        left: None,
        right: None,
        diff_type: DiffType::Changed,
        explanation: "x".into(),
        severity: dbchunk::diff::Severity::Error,
        row_index,
    };
    let lines: Vec<String> = [mk(0, 10), mk(1, 11), mk(1, 12), mk(2, 20)]
        .iter()
        .map(|r| serde_json::to_string(r).unwrap())
        .collect();
    std::fs::write(&output, lines.join("\n") + "\n").unwrap();

    let mut cp = Checkpoint::new(
        Uuid::new_v4(),
        "hash",
        &[
            dbchunk::plan::Partition::inclusive(0, KeyValue::Int(1), KeyValue::Int(10)),
            dbchunk::plan::Partition::inclusive(1, KeyValue::Int(1), KeyValue::Int(10)),
            dbchunk::plan::Partition::inclusive(2, KeyValue::Int(1), KeyValue::Int(10)),
        ],
    );
    cp.mark_done(0, 1, None);
    cp.mark_in_progress(1);
    cp.mark_done(2, 1, None);

    let next_index = engine::filter_resume_output(&output, &cp).unwrap();
    assert_eq!(next_index, 21);
    let kept = read_jsonl(&output);
    assert_eq!(kept.len(), 2);
    assert_eq!(kept[0].partition_id, 0);
    assert_eq!(kept[1].partition_id, 2);
    // Missing file -> 0, no error.
    assert_eq!(
        engine::filter_resume_output(&dir.path().join("nope.jsonl"), &cp).unwrap(),
        0
    );
}

#[tokio::test]
async fn progress_from_checkpoint_includes_done_diffs_and_skipped() {
    let mut cp = Checkpoint::new(
        Uuid::new_v4(),
        "hash",
        &[
            dbchunk::plan::Partition::inclusive(0, KeyValue::Int(1), KeyValue::Int(10)),
            dbchunk::plan::Partition::inclusive(1, KeyValue::Int(1), KeyValue::Int(10)),
            dbchunk::plan::Partition::inclusive(2, KeyValue::Int(1), KeyValue::Int(10)),
        ],
    );
    cp.mark_done(0, 42, None);
    cp.mark_skipped(1);
    cp.mark_failed(2, "boom");
    let p = Progress::from_checkpoint(&cp);
    assert_eq!(p.total, 3);
    assert_eq!(p.done, 1);
    assert_eq!(p.skipped, 1);
    assert_eq!(p.failed, 1);
    assert_eq!(p.diffs_total, 42);
    assert_eq!(p.diff_by_partition.get(&0), Some(&42));
    assert_eq!(p.failed_partitions, vec![2]);
    assert_eq!(p.skipped_partitions, vec![1]);
}

#[test]
fn checkpoint_file_stays_valid_when_rewritten_repeatedly() {
    // Simulates interrupted writes: a leftover temp file must not corrupt the
    // previous checkpoint, and the next atomic write must succeed.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("checkpoint.json");
    let mut cp = Checkpoint::new(
        Uuid::new_v4(),
        "hash",
        &[dbchunk::plan::Partition::inclusive(
            0,
            KeyValue::Int(1),
            KeyValue::Int(10),
        )],
    );
    Checkpoint::write_atomic(&path, &cp).unwrap();
    for i in 0..10u64 {
        cp.mark_in_progress(0);
        Checkpoint::write_atomic(&path, &cp).unwrap();
        std::fs::write(
            dir.path().join(format!(".checkpoint.json.tmp.{i}")),
            b"partial",
        )
        .unwrap();
        let loaded = Checkpoint::read(&path).unwrap();
        assert_eq!(loaded.job_id, cp.job_id);
        assert_eq!(loaded.partitions.len(), 1);
        if i % 2 == 0 {
            cp.mark_done(0, i, Some(KeyValue::Int(i as i64)));
        }
    }
    cp.mark_done(0, 9, Some(KeyValue::Int(9)));
    Checkpoint::write_atomic(&path, &cp).unwrap();
    assert_eq!(Checkpoint::read(&path).unwrap(), cp);
}

#[tokio::test]
async fn cli_compare_and_resume_on_finished_checkpoint() {
    let _guard = TEST_LOCK.lock().await;
    common::ensure_fixtures().await;
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("plan.yaml");
    let output = dir.path().join("diffs.jsonl");
    let cp_dir = dir.path().join("cp");
    let yaml = format!(
        "source:\n  dsn: {dsn}\n  table: t1\ntarget:\n  dsn: {dsn}\n  table: t2\nkey: [id]\ncolumns: \"*\"\nmode: strict\npartitioning:\n  strategy: auto\n  count: 4\nbatch_size: 1000\nparallelism: 2\n",
        dsn = database_url()
    );
    std::fs::write(&config, yaml).unwrap();
    let bin = env!("CARGO_BIN_EXE_dbchunk");
    let status = std::process::Command::new(bin)
        .args([
            "compare",
            "--config",
            config.to_str().unwrap(),
            "--output",
            output.to_str().unwrap(),
            "--checkpoint-dir",
            cp_dir.to_str().unwrap(),
        ])
        .status()
        .unwrap();
    assert!(status.success());
    let records = read_jsonl(&output);
    assert_eq!(records.len(), 102);
    let cp_file = cp_dir.join("checkpoint.json");
    let cp = Checkpoint::read(&cp_file).unwrap();
    assert!(cp
        .partitions
        .iter()
        .all(|p| p.status == PartitionStatus::Done));

    // Resume from a finished checkpoint: nothing is re-emitted, no duplicates.
    let status = std::process::Command::new(bin)
        .args([
            "resume",
            "--checkpoint",
            cp_file.to_str().unwrap(),
            "--config",
            config.to_str().unwrap(),
            "--output",
            output.to_str().unwrap(),
        ])
        .status()
        .unwrap();
    assert!(status.success());
    let after = read_jsonl(&output);
    assert_eq!(after.len(), 102);
    let mut indices = BTreeSet::new();
    assert!(after.iter().all(|r| indices.insert(r.row_index)));
}
