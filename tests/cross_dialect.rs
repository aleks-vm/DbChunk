mod common;

use std::path::Path;

use dbchunk::diff::DiffType;
use dbchunk::engine;
use dbchunk::output::report::Report;
use dbchunk::plan::{Columns, Mode, PartitionStrategy, Partitioning, Plan, SourceSpec, Tolerance};
use dbchunk::worker::hash_filter::HashResult;

use common::{database_url, mysql_url};

static TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn fixtures() {
    common::ensure_fixtures().await;
    common::ensure_mysql_fixtures().await;
}

fn plan(
    source_dsn: &str,
    source_table: &str,
    target_dsn: &str,
    target_table: &str,
    key: &[&str],
    mode: Mode,
    partitions: usize,
) -> Plan {
    Plan {
        source: SourceSpec::new(source_dsn, source_table),
        target: SourceSpec::new(target_dsn, target_table),
        key: key.iter().map(|s| s.to_string()).collect(),
        columns: Columns::All,
        mode,
        tolerances: Tolerance::default(),
        partitioning: Partitioning {
            strategy: PartitionStrategy::Auto,
            count: partitions,
            boundaries: Vec::new(),
        },
        batch_size: 1000,
        parallelism: 2,
        max_group_size: 10000,
        allow_null_key: false,
        statement_timeout_ms: None,
        aggregate_timeout_ms: 30_000,
    }
}

fn write_plan(dir: &Path, plan: &Plan) -> std::path::PathBuf {
    let path = dir.join("plan.yaml");
    std::fs::write(&path, serde_yaml::to_string(plan).unwrap()).unwrap();
    path
}

#[tokio::test]
async fn cross_dialect_strict_pg_to_mysql_counts_102() {
    let _guard = TEST_LOCK.lock().await;
    fixtures().await;
    let dir = tempfile::tempdir().unwrap();
    let p = plan(
        &database_url(),
        "t1",
        &mysql_url(),
        "my_t2",
        &["id"],
        Mode::Strict,
        4,
    );
    let config = write_plan(dir.path(), &p);
    let output = dir.path().join("diffs.jsonl");
    let outcome = engine::run_compare(&config, &output, None, 64)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(outcome.written, 102);
    let report = Report::from_progress(&outcome.progress);
    assert_eq!(report.summary.diffs_total, 102);
    assert_eq!(report.summary.total_partitions, 4);
    assert_eq!(report.summary.done_partitions, 4);
    assert_eq!(report.summary.failed_partitions, 0);
    assert_eq!(report.count_by_type(DiffType::Changed), 100);
    assert_eq!(report.count_by_type(DiffType::MissingLeft), 1);
    assert_eq!(report.count_by_type(DiffType::MissingRight), 1);
    assert_eq!(report.by_column.get("amount"), Some(&100));
    assert!(report.summary.matched_rows > 9000);
    assert!(report
        .warnings
        .iter()
        .any(|w| w.contains("cross-database comparison")));

    let content = std::fs::read_to_string(&output).unwrap();
    let records: Vec<dbchunk::diff::DiffRecord> = content
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(records.len(), 102);
    assert!(records
        .iter()
        .any(|r| r.diff_type == DiffType::MissingRight
            && r.key == vec![dbchunk::diff::KeyValue::Int(5)]));
    assert!(records.iter().any(|r| {
        let key_json = serde_json::to_string(&r.key).unwrap();
        r.diff_type == DiffType::MissingLeft && key_json.contains("99999")
    }));
}

#[tokio::test]
async fn cross_dialect_fast_skips_identical_tables_via_portable_hash() {
    let _guard = TEST_LOCK.lock().await;
    fixtures().await;
    let dir = tempfile::tempdir().unwrap();
    let p = plan(
        &database_url(),
        "t_ident",
        &mysql_url(),
        "my_ident",
        &["id"],
        Mode::Fast,
        4,
    );
    let config = write_plan(dir.path(), &p);
    let output = dir.path().join("diffs.jsonl");
    let outcome = engine::run_compare(&config, &output, None, 64)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(outcome.written, 0);
    assert_eq!(outcome.progress.diffs_total, 0);
    assert_eq!(outcome.progress.skipped, 4);
    assert_eq!(outcome.progress.done, 0);
    assert_eq!(outcome.progress.skipped_partitions.len(), 4);
    assert!(outcome.progress.failed_partitions.is_empty());
}

#[tokio::test]
async fn cross_dialect_fast_falls_back_to_strict_on_mismatch() {
    let _guard = TEST_LOCK.lock().await;
    fixtures().await;
    let dir = tempfile::tempdir().unwrap();
    let p = plan(
        &database_url(),
        "t1",
        &mysql_url(),
        "my_t2",
        &["id"],
        Mode::Fast,
        4,
    );
    let config = write_plan(dir.path(), &p);
    let output = dir.path().join("diffs.jsonl");
    let outcome = engine::run_compare(&config, &output, None, 64)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(outcome.written, 102);
    let report = Report::from_progress(&outcome.progress);
    assert_eq!(report.summary.diffs_total, 102);
    assert_eq!(report.count_by_type(DiffType::Changed), 100);
    assert_eq!(report.count_by_type(DiffType::MissingLeft), 1);
    assert_eq!(report.count_by_type(DiffType::MissingRight), 1);
}

#[tokio::test]
async fn cross_dialect_precheck_matches_and_mismatches() {
    let _guard = TEST_LOCK.lock().await;
    fixtures().await;

    let identical = plan(
        &database_url(),
        "t_ident",
        &mysql_url(),
        "my_ident",
        &["id"],
        Mode::Precheck,
        4,
    );
    assert_eq!(
        engine::precheck_plan(&identical).await.unwrap(),
        HashResult::Match
    );

    let different = plan(
        &database_url(),
        "t1",
        &mysql_url(),
        "my_t2",
        &["id"],
        Mode::Precheck,
        4,
    );
    assert_eq!(
        engine::precheck_plan(&different).await.unwrap(),
        HashResult::Mismatch
    );

    // Same rows in a differently named MySQL table still match.
    let same = plan(
        &database_url(),
        "t1",
        &mysql_url(),
        "my_ident",
        &["id"],
        Mode::Precheck,
        4,
    );
    assert_eq!(
        engine::precheck_plan(&same).await.unwrap(),
        HashResult::Match
    );

    // CLI precheck emits JSON with the verdict on stdout.
    let dir = tempfile::tempdir().unwrap();
    let config = write_plan(dir.path(), &identical);
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_dbchunk"))
        .args(["precheck", "--config", config.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    let parsed: serde_json::Value = serde_json::from_str(stdout.trim()).unwrap();
    assert_eq!(parsed["result"], "match");
    assert_eq!(parsed["identical"], true);
}

#[tokio::test]
async fn cross_dialect_string_keys_and_duplicate_keys_strict() {
    let _guard = TEST_LOCK.lock().await;
    fixtures().await;

    // Byte-ordered text key: PG COLLATE "C" vs MySQL CAST AS BINARY.
    let dir = tempfile::tempdir().unwrap();
    let p = plan(
        &database_url(),
        "coll_a",
        &mysql_url(),
        "my_str",
        &["k"],
        Mode::Strict,
        4,
    );
    let config = write_plan(dir.path(), &p);
    let output = dir.path().join("diffs.jsonl");
    let outcome = engine::run_compare(&config, &output, None, 64)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(outcome.written, 0, "progress: {:?}", outcome.progress);
    assert_eq!(outcome.progress.diffs_total, 0);
    assert_eq!(outcome.progress.matched_rows, 6);
    assert!(outcome.progress.failed_partitions.is_empty());

    // Duplicate keys across dialects.
    let dir = tempfile::tempdir().unwrap();
    let p = plan(
        &database_url(),
        "t3",
        &mysql_url(),
        "my_t3",
        &["id"],
        Mode::Strict,
        4,
    );
    let config = write_plan(dir.path(), &p);
    let output = dir.path().join("diffs.jsonl");
    let outcome = engine::run_compare(&config, &output, None, 64)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(outcome.written, 0, "progress: {:?}", outcome.progress);
    assert_eq!(outcome.progress.matched_rows, 5);
}

#[tokio::test]
async fn mysql_to_mysql_strict_and_fast_modes() {
    let _guard = TEST_LOCK.lock().await;
    fixtures().await;
    let dir = tempfile::tempdir().unwrap();

    let strict = plan(
        &mysql_url(),
        "my_t1",
        &mysql_url(),
        "my_t2",
        &["id"],
        Mode::Strict,
        4,
    );
    let config = write_plan(dir.path(), &strict);
    let output = dir.path().join("strict.jsonl");
    let outcome = engine::run_compare(&config, &output, None, 64)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(outcome.written, 102);
    let report = Report::from_progress(&outcome.progress);
    assert_eq!(report.count_by_type(DiffType::Changed), 100);
    assert_eq!(report.count_by_type(DiffType::MissingLeft), 1);
    assert_eq!(report.count_by_type(DiffType::MissingRight), 1);

    let fast_ident = plan(
        &mysql_url(),
        "my_t1",
        &mysql_url(),
        "my_ident",
        &["id"],
        Mode::Fast,
        4,
    );
    let config = write_plan(dir.path(), &fast_ident);
    let output = dir.path().join("fast_ident.jsonl");
    let outcome = engine::run_compare(&config, &output, None, 64)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(outcome.written, 0);
    assert_eq!(outcome.progress.skipped, 4);
    assert_eq!(outcome.progress.done, 0);

    let fast_diff = plan(
        &mysql_url(),
        "my_t1",
        &mysql_url(),
        "my_t2",
        &["id"],
        Mode::Fast,
        4,
    );
    let config = write_plan(dir.path(), &fast_diff);
    let output = dir.path().join("fast_diff.jsonl");
    let outcome = engine::run_compare(&config, &output, None, 64)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(outcome.written, 102);
}

#[tokio::test]
async fn prepare_rejects_unsupported_dsn_without_leaking_credentials() {
    let p = plan(
        "oracle://scott:tiger@db.example/x",
        "t1",
        &mysql_url(),
        "my_t1",
        &["id"],
        Mode::Strict,
        1,
    );
    let err = match engine::prepare(&p).await {
        Ok(_) => panic!("expected unsupported scheme error"),
        Err(e) => format!("{e:#}"),
    };
    assert!(err.contains("unsupported DSN scheme"), "error: {err}");
    assert!(err.contains("oracle"), "error: {err}");
    assert!(!err.contains("tiger"), "error leaked credentials: {err}");
    assert!(!err.contains("scott"), "error leaked credentials: {err}");

    let p = plan(
        "not-a-dsn",
        "t1",
        &mysql_url(),
        "my_t1",
        &["id"],
        Mode::Strict,
        1,
    );
    let err = match engine::prepare(&p).await {
        Ok(_) => panic!("expected missing scheme error"),
        Err(e) => format!("{e:#}"),
    };
    assert!(err.contains("missing scheme"), "error: {err}");
    assert!(!err.contains("not-a-dsn"), "error echoed dsn: {err}");
}
