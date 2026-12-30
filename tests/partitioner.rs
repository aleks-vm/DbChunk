mod common;

use common::{key, pg_source};
use dbchunk::diff::KeyValue;
use dbchunk::plan::{Partition, PartitionStrategy};
use dbchunk::source::postgres::PgSource;
use dbchunk::source::{Source, TableRef};
use dbchunk::worker::partitioner::{partition_range, Partitioner};

#[tokio::test]
async fn auto_partitions_10000_rows_into_4() {
    let src = pg_source().await;
    let t1 = TableRef::new("t1", None);
    let parts = Partitioner::plan(
        &src,
        &src,
        &t1,
        &t1,
        &key(),
        PartitionStrategy::Auto,
        4,
        &[],
    )
    .await
    .unwrap();
    assert_eq!(parts.len(), 4);
    assert_eq!(
        parts[0],
        Partition::new(0, KeyValue::Int(1), KeyValue::Int(2501))
    );
    assert_eq!(
        parts[1],
        Partition::new(1, KeyValue::Int(2501), KeyValue::Int(5001))
    );
    assert_eq!(
        parts[2],
        Partition::new(2, KeyValue::Int(5001), KeyValue::Int(7501))
    );
    assert_eq!(
        parts[3],
        Partition::inclusive(3, KeyValue::Int(7501), KeyValue::Int(10000))
    );
    // Coverage: sum of counts equals table size, no overlaps.
    let mut total = 0;
    for p in &parts {
        let c = src
            .count(&t1, Some(&partition_range(p)), &key())
            .await
            .unwrap();
        assert_eq!(c, 2500);
        total += c;
    }
    assert_eq!(total, 10000);
}

#[tokio::test]
async fn explicit_ranges() {
    let src = pg_source().await;
    let t1 = TableRef::new("t1", None);
    let boundaries = vec![KeyValue::Int(1), KeyValue::Int(5001), KeyValue::Int(9001)];
    let parts = Partitioner::plan(
        &src,
        &src,
        &t1,
        &t1,
        &key(),
        PartitionStrategy::Ranges,
        0,
        &boundaries,
    )
    .await
    .unwrap();
    assert_eq!(parts.len(), 3);
    assert_eq!(
        parts[0],
        Partition::new(0, KeyValue::Int(1), KeyValue::Int(5001))
    );
    assert_eq!(
        parts[1],
        Partition::new(1, KeyValue::Int(5001), KeyValue::Int(9001))
    );
    assert_eq!(
        parts[2],
        Partition::inclusive(2, KeyValue::Int(9001), KeyValue::Int(10000))
    );
    let mut counts = Vec::new();
    for p in &parts {
        let range = partition_range(p);
        counts.push(src.count(&t1, Some(&range), &key()).await.unwrap());
    }
    assert_eq!(counts, vec![5000, 4000, 1000]);
}

#[tokio::test]
async fn strategy_none_gives_single_partition() {
    let src = pg_source().await;
    let t1 = TableRef::new("t1", None);
    let parts = Partitioner::plan(
        &src,
        &src,
        &t1,
        &t1,
        &key(),
        PartitionStrategy::None,
        16,
        &[],
    )
    .await
    .unwrap();
    assert_eq!(parts.len(), 1);
    assert_eq!(parts[0].from, KeyValue::Int(1));
    assert_eq!(parts[0].to, KeyValue::Int(10000));
    assert!(parts[0].inclusive_to);
}

#[tokio::test]
async fn string_key_uses_binary_collation() {
    let src = pg_source().await;
    let table = TableRef::new("str_keys", None);
    let k = vec!["k".to_string()];
    let (min, max) = src.minmax(&table, &k).await.unwrap();
    // Binary (C) order: 'A' < 'B' < 'Z' < 'a' < 'b' < 'z'.
    assert_eq!(min, KeyValue::String("A".into()));
    assert_eq!(max, KeyValue::String("z".into()));

    let parts = Partitioner::plan(
        &src,
        &src,
        &table,
        &table,
        &k,
        PartitionStrategy::Auto,
        2,
        &[],
    )
    .await
    .unwrap();
    assert!(!parts.is_empty());
    assert_eq!(parts[0].from, KeyValue::String("A".into()));
    assert_eq!(parts.last().unwrap().to, KeyValue::String("z".into()));
    for w in parts.windows(2) {
        assert!(
            w[0].to <= w[1].from,
            "partitions must be ordered: {:?} {:?}",
            w[0],
            w[1]
        );
    }
    // Every key is covered exactly once.
    let mut total = 0;
    for p in &parts {
        total += src
            .count(&table, Some(&partition_range(p)), &k)
            .await
            .unwrap();
    }
    assert_eq!(total, 6);
}

#[tokio::test]
async fn skew_is_rebalanced_by_quantiles() {
    let src = pg_source().await;
    let table = TableRef::new("skew_ids", None);
    let parts = Partitioner::plan(
        &src,
        &src,
        &table,
        &table,
        &key(),
        PartitionStrategy::Auto,
        4,
        &[],
    )
    .await
    .unwrap();
    assert!(
        parts.len() >= 2,
        "expected quantile rebalancing, got {:?}",
        parts
    );
    let mut max_count = 0u64;
    let mut total = 0u64;
    for p in &parts {
        let c = src
            .count(&table, Some(&partition_range(p)), &key())
            .await
            .unwrap();
        max_count = max_count.max(c);
        total += c;
    }
    assert_eq!(total, 10000);
    // Without rebalancing the last partition would hold 9900 rows (99%).
    assert!(
        max_count * 2 <= total,
        "partition still skewed: max {max_count} of {total} ({:?})",
        parts
    );
}

#[tokio::test]
async fn timestamp_string_boundaries_are_normalized() {
    let pool = sqlx::PgPool::connect(&common::database_url())
        .await
        .unwrap();
    sqlx::raw_sql(
        "DROP TABLE IF EXISTS ts_keys; \
         CREATE TABLE ts_keys (id integer NOT NULL, ts timestamptz NOT NULL, v text); \
         INSERT INTO ts_keys (id, ts, v) VALUES \
           (1, '2024-01-01T00:00:00Z', 'a'), \
           (2, '2024-01-02T00:00:00Z', 'b'), \
           (3, '2024-01-03T00:00:00Z', 'c'), \
           (4, '2024-01-04T00:00:00Z', 'd'), \
           (5, '2024-01-05T00:00:00Z', 'e');",
    )
    .execute(&pool)
    .await
    .unwrap();
    let src = PgSource::from_pool(pool);
    let table = TableRef::new("ts_keys", None);
    let k = vec!["ts".to_string()];
    // Boundaries arrive as strings when parsed from a YAML plan.
    let boundaries = vec![
        KeyValue::String("2024-01-01T00:00:00Z".into()),
        KeyValue::String("2024-01-03T00:00:00Z".into()),
        KeyValue::String("2024-01-05T00:00:00Z".into()),
    ];
    let parts = Partitioner::plan(
        &src,
        &src,
        &table,
        &table,
        &k,
        PartitionStrategy::Ranges,
        0,
        &boundaries,
    )
    .await
    .unwrap();
    // Boundaries [min, mid, max] produce [min, mid), [mid, max) and the
    // degenerate inclusive [max, max] partition that captures the max key.
    assert_eq!(parts.len(), 3);
    assert!(parts.iter().all(
        |p| matches!(p.from, KeyValue::Timestamp(_)) && matches!(p.to, KeyValue::Timestamp(_))
    ));
    let mut counts = Vec::new();
    for p in &parts {
        counts.push(
            src.count(&table, Some(&partition_range(p)), &k)
                .await
                .unwrap(),
        );
    }
    assert_eq!(counts, vec![2, 2, 1]);
}

#[tokio::test]
async fn empty_tables_give_no_partitions() {
    let pool = sqlx::PgPool::connect(&common::database_url())
        .await
        .unwrap();
    sqlx::raw_sql("CREATE TABLE IF NOT EXISTS empty_t (id integer NOT NULL)")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::raw_sql("TRUNCATE empty_t")
        .execute(&pool)
        .await
        .unwrap();
    let src = PgSource::from_pool(pool);
    let table = TableRef::new("empty_t", None);
    let parts = Partitioner::plan(
        &src,
        &src,
        &table,
        &table,
        &key(),
        PartitionStrategy::Auto,
        4,
        &[],
    )
    .await
    .unwrap();
    assert!(parts.is_empty());
}
