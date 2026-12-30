//! In-memory throughput benchmarks for the hot paths (Phase 17).
//!
//! Run with `cargo bench`. Database-backed end-to-end measurements are
//! documented separately in `BENCHMARKS.md`.

use std::hint::black_box;
use std::sync::Arc;

use chrono::{TimeZone, Utc};
use criterion::{criterion_group, criterion_main, Criterion, Throughput};
use dbchunk::arrow_util::{batch_from_rows, value_at};
use dbchunk::diff::Value;
use dbchunk::normalize::TypeNormalizer;
use dbchunk::plan::Tolerance;
use dbchunk::worker::merge_join::{merge_join, MergeJoinConfig};
use futures::stream;
use futures::StreamExt;
use rust_decimal::Decimal;

fn normalize_bench(c: &mut Criterion) {
    let pairs: Vec<(Value, Value)> = vec![
        (Value::Int(42), Value::Int(42)),
        (Value::Int(42), Value::Int(43)),
        (
            Value::Decimal(Decimal::new(12345, 2)),
            Value::Decimal(Decimal::new(12346, 2)),
        ),
        (Value::Float(1.5), Value::Float(1.5 + 1e-9)),
        (
            Value::String("hello world".into()),
            Value::String("hello world".into()),
        ),
        (
            Value::Timestamp(Utc.with_ymd_and_hms(2024, 1, 2, 3, 4, 5).unwrap()),
            Value::Timestamp(Utc.with_ymd_and_hms(2024, 1, 2, 3, 4, 5).unwrap()),
        ),
        (
            Value::Json(serde_json::json!({"b": 2, "a": [1, 2, 3]})),
            Value::Json(serde_json::json!({"a": [1, 2, 3], "b": 2})),
        ),
    ];
    let normalizer = TypeNormalizer::new(Tolerance::default());
    c.bench_function("normalize_mixed_values_10k", |b| {
        b.iter(|| {
            let mut equal = 0usize;
            for _ in 0..10_000 {
                for (l, r) in &pairs {
                    if normalizer.compare(l, r).is_equal() {
                        equal += 1;
                    }
                }
            }
            black_box(equal)
        })
    });
}

fn arrow_bench(c: &mut Criterion) {
    let names = vec![
        "id".to_string(),
        "name".to_string(),
        "amount".to_string(),
        "f".to_string(),
    ];
    let rows: Vec<Vec<Value>> = (0..1000)
        .map(|i| {
            vec![
                Value::Int(i),
                Value::String(format!("name_{i}")),
                Value::Decimal(Decimal::new(i % 1000, 2)),
                Value::Float(1.0),
            ]
        })
        .collect();
    let batch = batch_from_rows(&names, &rows).unwrap();

    let mut group = c.benchmark_group("arrow");
    group.throughput(Throughput::Elements(1000));
    group.bench_function("batch_from_rows_1k", |b| {
        b.iter(|| black_box(batch_from_rows(&names, &rows).unwrap()))
    });
    group.bench_function("value_at_1k_x_4col", |b| {
        b.iter(|| {
            let mut decoded = 0usize;
            for col in 0..batch.num_columns() {
                for row in 0..batch.num_rows() {
                    let value = value_at(batch.column(col), row).unwrap();
                    if matches!(value, Value::Null) {
                        decoded += 1;
                    }
                }
            }
            black_box(decoded)
        })
    });
    group.finish();
}

const MERGE_ROWS: usize = 50_000;
const MERGE_BATCH: usize = 1_000;

fn merge_bench(c: &mut Criterion) {
    let names = vec!["id".to_string(), "v".to_string()];
    let left: Vec<Vec<Vec<Value>>> = (0..MERGE_ROWS)
        .collect::<Vec<_>>()
        .chunks(MERGE_BATCH)
        .map(|chunk| {
            chunk
                .iter()
                .map(|i| vec![Value::Int(*i as i64), Value::String(format!("value_{i}"))])
                .collect()
        })
        .collect();
    let right: Vec<Vec<Vec<Value>>> = (0..MERGE_ROWS)
        .collect::<Vec<_>>()
        .chunks(MERGE_BATCH)
        .map(|chunk| {
            chunk
                .iter()
                .map(|i| {
                    let v = if i % 10 == 0 {
                        format!("changed_{i}")
                    } else {
                        format!("value_{i}")
                    };
                    vec![Value::Int(*i as i64), Value::String(v)]
                })
                .collect()
        })
        .collect();
    let left_batches: Vec<_> = left
        .iter()
        .map(|rows| batch_from_rows(&names, rows).unwrap())
        .collect();
    let right_batches: Vec<_> = right
        .iter()
        .map(|rows| batch_from_rows(&names, rows).unwrap())
        .collect();
    let left_batches = Arc::new(left_batches);
    let right_batches = Arc::new(right_batches);

    let rt = tokio::runtime::Runtime::new().unwrap();
    let mut group = c.benchmark_group("merge_join");
    group.throughput(Throughput::Elements(MERGE_ROWS as u64));
    group.bench_function("50k_rows_10pct_changed", |b| {
        b.iter(|| {
            let lb = (*left_batches).clone();
            let rb = (*right_batches).clone();
            let produced = rt.block_on(async move {
                let left_stream = stream::iter(lb.into_iter().map(Ok));
                let right_stream = stream::iter(rb.into_iter().map(Ok));
                let cfg = MergeJoinConfig::new(
                    0,
                    vec!["id".to_string()],
                    vec!["v".to_string()],
                    Tolerance::default(),
                );
                let mut diffs = merge_join(left_stream, right_stream, cfg);
                let mut count = 0usize;
                while let Some(item) = diffs.next().await {
                    item.unwrap();
                    count += 1;
                }
                count
            });
            black_box(produced)
        })
    });
    group.finish();
}

criterion_group!(benches, normalize_bench, arrow_bench, merge_bench);
criterion_main!(benches);
