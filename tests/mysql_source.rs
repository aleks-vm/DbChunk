mod common;

use std::collections::HashMap;
use std::str::FromStr;

use chrono::{NaiveDate, TimeZone, Utc};
use dbchunk::arrow_util::value_at;
use dbchunk::diff::{KeyValue, Value};
use dbchunk::source::mysql::{MysqlOptions, MysqlSource};
use dbchunk::source::portable_hash;
use dbchunk::source::{Dialect, KeyRange, Source, TableRef};
use futures::StreamExt;
use rust_decimal::Decimal;

static TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn table(name: &str) -> TableRef {
    TableRef::new(name, None)
}

#[tokio::test]
async fn mysql_metadata_types_and_capabilities() {
    let _guard = TEST_LOCK.lock().await;
    let my = common::mysql_source().await;
    assert_eq!(my.sql_dialect(), Dialect::MySql);
    assert!(my.cursor_supported());
    assert_eq!(my.options().aggregate_timeout_ms, 30_000);

    let meta = my.metadata(&table("my_pk")).await.unwrap();
    assert_eq!(meta.primary_key, vec!["id".to_string()]);
    let types: HashMap<String, String> = meta
        .columns
        .iter()
        .map(|c| (c.name.clone(), c.data_type.clone()))
        .collect();
    assert_eq!(types.get("id").map(String::as_str), Some("int"));
    assert_eq!(types.get("v").map(String::as_str), Some("text"));
    assert_eq!(types.get("b").map(String::as_str), Some("boolean"));
    assert_eq!(types.get("d").map(String::as_str), Some("datetime"));
    assert_eq!(types.get("ts").map(String::as_str), Some("timestamp"));
    assert_eq!(types.get("dt").map(String::as_str), Some("date"));
    assert_eq!(types.get("tm").map(String::as_str), Some("time"));
    assert_eq!(types.get("dec_col").map(String::as_str), Some("decimal"));
    assert_eq!(types.get("bin_col").map(String::as_str), Some("varbinary"));
    assert!(meta.columns.iter().all(|c| c.nullable || c.name == "id"));
    assert!(meta.has_column("v"));
    assert!(!meta.has_column("missing"));

    // Metadata is cached and table-not-found is a config error.
    let again = my.metadata(&table("my_pk")).await.unwrap();
    assert_eq!(again, meta);
    let err = my.metadata(&table("no_such_table_xyz")).await.unwrap_err();
    assert!(matches!(err, dbchunk::source::SourceError::Config(_)));

    // PK-less table has empty primary_key.
    let no_pk = my.metadata(&table("my_t1")).await.unwrap();
    assert!(no_pk.primary_key.is_empty());
}

#[tokio::test]
async fn mysql_index_null_keys_and_stats() {
    let _guard = TEST_LOCK.lock().await;
    let my = common::mysql_source().await;

    assert!(my.has_index(&table("my_pk"), &["id".into()]).await.unwrap());
    assert!(my
        .has_index(&table("my_idx"), &["id".into()])
        .await
        .unwrap());
    assert!(!my.has_index(&table("my_t1"), &["id".into()]).await.unwrap());

    assert_eq!(
        my.null_key_count(&table("my_null"), &["id".into()])
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        my.null_key_count(&table("my_pk"), &["id".into()])
            .await
            .unwrap(),
        0
    );
    assert_eq!(my.null_key_count(&table("my_pk"), &[]).await.unwrap(), 0);
    assert!(my
        .null_key_count(&table("my_pk"), &["missing".into()])
        .await
        .is_err());

    let count = my
        .count(&table("my_t1"), None, &["id".into()])
        .await
        .unwrap();
    assert_eq!(count, 10_000);
    let range = KeyRange::new(KeyValue::Int(10), KeyValue::Int(20));
    assert_eq!(
        my.count(&table("my_t1"), Some(&range), &["id".into()])
            .await
            .unwrap(),
        10
    );
    let empty_range = KeyRange::new(KeyValue::Int(20000), KeyValue::Int(30000));
    assert_eq!(
        my.count(&table("my_t1"), Some(&empty_range), &["id".into()])
            .await
            .unwrap(),
        0
    );

    let (min, max) = my.minmax(&table("my_t1"), &["id".into()]).await.unwrap();
    assert_eq!(min, KeyValue::Int(1));
    assert_eq!(max, KeyValue::Int(10_000));

    let boundaries = my
        .quantiles(&table("my_t1"), &["id".into()], 4)
        .await
        .unwrap();
    assert_eq!(
        boundaries,
        vec![
            KeyValue::Int(2501),
            KeyValue::Int(5001),
            KeyValue::Int(7501)
        ]
    );
    assert!(my
        .quantiles(&table("my_t1"), &["id".into()], 1)
        .await
        .unwrap()
        .is_empty());
    let str_boundaries = my
        .quantiles(&table("my_str"), &["k".into()], 3)
        .await
        .unwrap();
    assert_eq!(
        str_boundaries,
        vec![KeyValue::String("Z".into()), KeyValue::String("b".into())]
    );
}

#[tokio::test]
async fn mysql_stream_string_keys_are_byte_ordered_and_filterable() {
    let _guard = TEST_LOCK.lock().await;
    let my = common::mysql_source().await;
    let key = vec!["k".to_string()];

    let mut stream = my
        .stream_range(&table("my_str"), None, &key, &[], 2)
        .await
        .unwrap();
    let mut keys = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch = batch.unwrap();
        for row in 0..batch.num_rows() {
            match value_at(batch.column(0), row).unwrap() {
                Value::String(s) => keys.push(s),
                other => panic!("unexpected key value {other:?}"),
            }
        }
    }
    assert_eq!(keys, vec!["A", "B", "Z", "a", "b", "z"]);

    let range = KeyRange::new(KeyValue::String("B".into()), KeyValue::String("a".into()));
    let mut stream = my
        .stream_range(&table("my_str"), Some(&range), &key, &[], 10)
        .await
        .unwrap();
    let mut keys = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch = batch.unwrap();
        for row in 0..batch.num_rows() {
            if let Value::String(s) = value_at(batch.column(0), row).unwrap() {
                keys.push(s);
            }
        }
    }
    assert_eq!(keys, vec!["B", "Z"]);
}

#[tokio::test]
async fn mysql_stream_decodes_all_supported_types() {
    let _guard = TEST_LOCK.lock().await;
    let my = common::mysql_source().await;
    let cols: Vec<String> = ["v", "b", "d", "ts", "dt", "tm", "dec_col", "bin_col"]
        .iter()
        .map(|s| s.to_string())
        .collect();
    let mut stream = my
        .stream_range(&table("my_pk"), None, &["id".to_string()], &cols, 10)
        .await
        .unwrap();
    let batch = stream.next().await.unwrap().unwrap();
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(batch.num_columns(), 9);
    let values: Vec<Value> = (0..9)
        .map(|i| value_at(batch.column(i), 0).unwrap())
        .collect();
    assert_eq!(values[0], Value::Int(1));
    assert_eq!(values[1], Value::String("hello".into()));
    assert_eq!(values[2], Value::Bool(true));

    let naive = NaiveDate::from_ymd_opt(2024, 1, 2)
        .unwrap()
        .and_hms_opt(3, 4, 5)
        .unwrap();
    assert_eq!(values[3], Value::NaiveTimestamp(naive));
    assert_eq!(
        values[4],
        Value::Timestamp(Utc.with_ymd_and_hms(2024, 1, 2, 3, 4, 5).unwrap())
    );
    assert_eq!(
        values[5],
        Value::Date(NaiveDate::from_ymd_opt(2024, 1, 2).unwrap())
    );
    assert_eq!(
        values[6],
        Value::Time(chrono::NaiveTime::from_hms_opt(3, 4, 5).unwrap())
    );
    match &values[7] {
        Value::Decimal(d) => {
            assert_eq!(
                d.normalize(),
                Decimal::from_str("123.45").unwrap().normalize()
            );
        }
        other => panic!("expected decimal, got {other:?}"),
    }
    assert_eq!(values[8], Value::Bytes(vec![0xDE, 0xAD, 0xBE, 0xEF]));
}

#[tokio::test]
async fn mysql_stream_handles_nulls_and_batches() {
    let _guard = TEST_LOCK.lock().await;
    let my = common::mysql_source().await;
    let key = vec!["id".to_string()];

    // NULL key rows are orderable and decode as Null.
    let mut stream = my
        .stream_range(&table("my_null"), None, &key, &["v".to_string()], 10)
        .await
        .unwrap();
    let batch = stream.next().await.unwrap().unwrap();
    assert_eq!(batch.num_rows(), 3);
    let ids: Vec<Value> = (0..3)
        .map(|i| value_at(batch.column(0), i).unwrap())
        .collect();
    assert!(ids.contains(&Value::Null));
    let vs: Vec<Value> = (0..3)
        .map(|i| value_at(batch.column(1), i).unwrap())
        .collect();
    assert!(vs.contains(&Value::String("b".into())));

    // Multi-batch streaming yields every row in order.
    let mut stream = my
        .stream_range(
            &table("my_t1"),
            None,
            &key,
            &["name".to_string(), "amount".to_string()],
            333,
        )
        .await
        .unwrap();
    let mut rows = 0usize;
    let mut first = None;
    let mut last = None;
    while let Some(batch) = stream.next().await {
        let batch = batch.unwrap();
        assert!(batch.num_rows() <= 333);
        for i in 0..batch.num_rows() {
            let id = match value_at(batch.column(0), i).unwrap() {
                Value::Int(v) => v,
                other => panic!("unexpected id {other:?}"),
            };
            if first.is_none() {
                first = Some(id);
            }
            last = Some(id);
            rows += 1;
        }
    }
    assert_eq!(rows, 10_000);
    assert_eq!(first, Some(1));
    assert_eq!(last, Some(10_000));

    // Invalid projections and empty keys are rejected.
    assert!(my
        .stream_range(&table("my_t1"), None, &[], &[], 10)
        .await
        .is_err());
    assert!(my
        .stream_range(&table("my_t1"), None, &key, &["nope".into()], 10)
        .await
        .is_err());
    assert!(my
        .stream_range(&table("my_t1"), None, &key, &[], 0)
        .await
        .is_err());
}

#[tokio::test]
async fn mysql_cursor_fallback_paginates_with_limit_offset() {
    let _guard = TEST_LOCK.lock().await;
    common::ensure_mysql_fixtures().await;
    let my = MysqlSource::new_with_options(
        &common::mysql_url(),
        MysqlOptions {
            cursor_fallback: true,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(!my.cursor_supported());

    let key = vec!["id".to_string()];
    let mut stream = my
        .stream_range(&table("my_t1"), None, &key, &["name".to_string()], 777)
        .await
        .unwrap();
    let mut ids = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch = batch.unwrap();
        for i in 0..batch.num_rows() {
            if let Value::Int(v) = value_at(batch.column(0), i).unwrap() {
                ids.push(v);
            }
        }
    }
    assert_eq!(ids.len(), 10_000);
    assert_eq!(ids[0], 1);
    assert_eq!(ids[9_999], 10_000);
    assert!(ids.windows(2).all(|w| w[0] < w[1]));

    // Range predicate binds compose with LIMIT/OFFSET binds.
    let range = KeyRange::new(KeyValue::Int(100), KeyValue::Int(120));
    let mut stream = my
        .stream_range(&table("my_t1"), Some(&range), &key, &[], 7)
        .await
        .unwrap();
    let mut ids = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch = batch.unwrap();
        for i in 0..batch.num_rows() {
            if let Value::Int(v) = value_at(batch.column(0), i).unwrap() {
                ids.push(v);
            }
        }
    }
    assert_eq!(ids, (100..120).collect::<Vec<i64>>());
}

#[tokio::test]
async fn mysql_hash_is_portable_and_matches_postgres() {
    let _guard = TEST_LOCK.lock().await;
    common::ensure_fixtures().await;
    let pg = common::pg_source().await;
    let my = common::mysql_source().await;
    let key = vec!["id".to_string()];
    let cols = vec!["name".to_string(), "amount".to_string(), "f".to_string()];

    let pg_t1 = table("t1");
    let my_t1 = table("my_t1");
    let pg_hash = portable_hash(&pg, &pg_t1, None, &key, &cols).await.unwrap();
    let my_hash = my.hash(&my_t1, None, &key, &cols).await.unwrap();
    let my_portable = portable_hash(&my, &my_t1, None, &key, &cols).await.unwrap();
    assert_eq!(my_hash, my_portable);
    assert_eq!(pg_hash, my_hash);

    // Identical tables on both sides agree; changed table differs.
    let pg_ident = portable_hash(&pg, &table("t_ident"), None, &key, &cols)
        .await
        .unwrap();
    let my_ident = my
        .hash(&table("my_ident"), None, &key, &cols)
        .await
        .unwrap();
    assert_eq!(pg_ident, my_ident);
    let my_t2 = my.hash(&table("my_t2"), None, &key, &cols).await.unwrap();
    assert_ne!(my_hash, my_t2);

    // Range hashes agree across dialects and match per-partition counts.
    let range = KeyRange::new(KeyValue::Int(100), KeyValue::Int(200));
    let pg_range = portable_hash(&pg, &pg_t1, Some(&range), &key, &cols)
        .await
        .unwrap();
    let my_range = my.hash(&my_t1, Some(&range), &key, &cols).await.unwrap();
    assert_eq!(pg_range, my_range);
    assert_ne!(pg_range, my_hash);

    let empty_range = KeyRange::new(KeyValue::Int(20000), KeyValue::Int(30000));
    assert_eq!(
        my.hash(&my_t1, Some(&empty_range), &key, &cols)
            .await
            .unwrap(),
        0
    );

    // Hash column validation errors on unknown columns.
    assert!(my.hash(&my_t1, None, &key, &["nope".into()]).await.is_err());
}

#[tokio::test]
async fn mysql_schema_qualified_access_and_errors() {
    let _guard = TEST_LOCK.lock().await;
    let my = common::mysql_source().await;
    let key = vec!["id".to_string()];
    let tbl = TableRef::new("my_t1", Some("testdb".into()));
    let meta = my.metadata(&tbl).await.unwrap();
    assert_eq!(meta.column_names(), vec!["id", "name", "amount", "f"]);
    assert_eq!(my.count(&tbl, None, &key).await.unwrap(), 10_000);
    let range = KeyRange::new(KeyValue::Int(1), KeyValue::Int(5));
    let mut stream = my
        .stream_range(&tbl, Some(&range), &key, &[], 10)
        .await
        .unwrap();
    let mut ids = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch = batch.unwrap();
        for i in 0..batch.num_rows() {
            if let Value::Int(v) = value_at(batch.column(0), i).unwrap() {
                ids.push(v);
            }
        }
    }
    assert_eq!(ids, vec![1, 2, 3, 4]);
    assert!(my
        .has_index(
            &TableRef::new("my_pk", Some("testdb".into())),
            &["id".into()]
        )
        .await
        .unwrap());
    assert_eq!(my.null_key_count(&tbl, &key).await.unwrap(), 0);
    assert_eq!(
        my.minmax(&tbl, &key).await.unwrap(),
        (KeyValue::Int(1), KeyValue::Int(10_000))
    );

    // Unknown schema is reported as missing table config error.
    let missing = TableRef::new("my_t1", Some("no_such_schema".into()));
    let err = my.metadata(&missing).await.unwrap_err();
    assert!(matches!(err, dbchunk::source::SourceError::Config(_)));

    // from_pool produces a working source with default options.
    let pool = sqlx::MySqlPool::connect(&common::mysql_url())
        .await
        .unwrap();
    let from_pool = MysqlSource::from_pool(pool);
    assert_eq!(
        from_pool.count(&table("my_t1"), None, &key).await.unwrap(),
        10_000
    );
    assert_eq!(from_pool.options().statement_timeout_ms, 0);
}
