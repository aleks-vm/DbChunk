//! Streaming merge-join over key-sorted Arrow batches (Phase 5).

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use arrow_array::RecordBatch;
use futures::stream::{BoxStream, Stream};
use futures::StreamExt;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

use crate::arrow_util::value_at;
use crate::diff::{DiffRecord, DiffType, KeyValue, Severity, Value};
use crate::normalize::{DiffResult, TypeNormalizer};
use crate::plan::Tolerance;
use crate::source::SourceError;

/// Row-level counters collected during a merge-join attempt.
#[derive(Debug, Default)]
pub struct MergeStats {
    pub matched_rows: AtomicU64,
    pub changed_rows: AtomicU64,
    pub missing_right: AtomicU64,
    pub missing_left: AtomicU64,
}

impl MergeStats {
    pub fn matched_rows(&self) -> u64 {
        self.matched_rows.load(Ordering::Relaxed)
    }

    pub fn changed_rows(&self) -> u64 {
        self.changed_rows.load(Ordering::Relaxed)
    }

    pub fn missing_right(&self) -> u64 {
        self.missing_right.load(Ordering::Relaxed)
    }

    pub fn missing_left(&self) -> u64 {
        self.missing_left.load(Ordering::Relaxed)
    }
}

#[derive(Debug, Clone)]
pub struct MergeJoinConfig {
    pub partition_id: u32,
    pub key_columns: Vec<String>,
    pub compare_columns: Vec<String>,
    pub tolerance: Tolerance,
    pub max_group_size: usize,
    pub start_row_index: u64,
    pub channel_capacity: usize,
    pub stats: Option<Arc<MergeStats>>,
}

impl MergeJoinConfig {
    pub fn new(
        partition_id: u32,
        key_columns: Vec<String>,
        compare_columns: Vec<String>,
        tolerance: Tolerance,
    ) -> Self {
        Self {
            partition_id,
            key_columns,
            compare_columns,
            tolerance,
            max_group_size: 10000,
            start_row_index: 0,
            channel_capacity: 256,
            stats: None,
        }
    }
}

#[derive(Debug, Clone)]
struct Row {
    key: Vec<KeyValue>,
    values: Vec<Value>,
}

fn row_from_batch(
    batch: &RecordBatch,
    idx: usize,
    nkeys: usize,
    ncompare: usize,
) -> Result<Row, SourceError> {
    if batch.num_columns() != nkeys + ncompare {
        return Err(SourceError::Codec(format!(
            "batch has {} columns, expected {} (keys) + {} (compare)",
            batch.num_columns(),
            nkeys,
            ncompare
        )));
    }
    let mut key = Vec::with_capacity(nkeys);
    for i in 0..nkeys {
        let v = value_at(batch.column(i), idx)?;
        let kv = KeyValue::from_value(&v).ok_or_else(|| {
            SourceError::Codec(format!(
                "value {v:?} of type {} cannot be used as a key",
                v.type_name()
            ))
        })?;
        key.push(kv);
    }
    let mut values = Vec::with_capacity(ncompare);
    for i in nkeys..nkeys + ncompare {
        values.push(value_at(batch.column(i), idx)?);
    }
    Ok(Row { key, values })
}

struct BatchCursor<S> {
    stream: S,
    batch: Option<RecordBatch>,
    idx: usize,
    nkeys: usize,
    ncompare: usize,
    finished: bool,
}

impl<S> BatchCursor<S>
where
    S: Stream<Item = Result<RecordBatch, SourceError>> + Unpin,
{
    fn new(stream: S, nkeys: usize, ncompare: usize) -> Self {
        Self {
            stream,
            batch: None,
            idx: 0,
            nkeys,
            ncompare,
            finished: false,
        }
    }

    async fn next_row(&mut self) -> Option<Result<Row, SourceError>> {
        loop {
            if let Some(batch) = &self.batch {
                if self.idx < batch.num_rows() {
                    let res = row_from_batch(batch, self.idx, self.nkeys, self.ncompare);
                    self.idx += 1;
                    return Some(res);
                }
                self.batch = None;
            }
            if self.finished {
                return None;
            }
            match self.stream.next().await {
                Some(Ok(batch)) => {
                    if batch.num_rows() == 0 {
                        continue;
                    }
                    self.idx = 0;
                    self.batch = Some(batch);
                }
                Some(Err(e)) => {
                    self.finished = true;
                    return Some(Err(e));
                }
                None => {
                    self.finished = true;
                    return None;
                }
            }
        }
    }
}

struct Group {
    rows: Vec<Row>,
    count: u64,
    overflowed: bool,
    multiset_hash: u64,
}

fn row_hash(row: &Row) -> u64 {
    let mut hasher = DefaultHasher::new();
    let canonical = serde_json::to_string(&row.values).unwrap_or_default();
    canonical.hash(&mut hasher);
    hasher.finish()
}

fn row_canonical(row: &Row) -> String {
    serde_json::to_string(&row.values).unwrap_or_default()
}

fn group_hash(group: &mut Group) -> u64 {
    if group.overflowed {
        return group.multiset_hash;
    }
    let mut acc: u64 = 0;
    for row in &group.rows {
        acc = acc.wrapping_add(row_hash(row));
    }
    acc
}

async fn collect_group<S>(
    cursor: &mut BatchCursor<S>,
    first: Row,
    key: &[KeyValue],
    max_group_size: usize,
) -> Result<(Group, Option<Row>), SourceError>
where
    S: Stream<Item = Result<RecordBatch, SourceError>> + Unpin,
{
    let mut group = Group {
        rows: vec![first],
        count: 1,
        overflowed: false,
        multiset_hash: 0,
    };
    loop {
        match cursor.next_row().await {
            Some(Ok(row)) => {
                if row.key == key {
                    group.count += 1;
                    if group.rows.len() < max_group_size {
                        group.rows.push(row);
                    } else {
                        if !group.overflowed {
                            group.overflowed = true;
                            let mut acc: u64 = 0;
                            for r in &group.rows {
                                acc = acc.wrapping_add(row_hash(r));
                            }
                            group.multiset_hash = acc;
                        }
                        group.multiset_hash = group.multiset_hash.wrapping_add(row_hash(&row));
                    }
                } else {
                    return Ok((group, Some(row)));
                }
            }
            Some(Err(e)) => return Err(e),
            None => return Ok((group, None)),
        }
    }
}

async fn send_record(tx: &mpsc::Sender<Result<DiffRecord, SourceError>>, rec: DiffRecord) -> bool {
    tx.send(Ok(rec)).await.is_ok()
}

async fn run_merge_join<L, R>(
    left: L,
    right: R,
    cfg: MergeJoinConfig,
    tx: mpsc::Sender<Result<DiffRecord, SourceError>>,
) -> Result<(), SourceError>
where
    L: Stream<Item = Result<RecordBatch, SourceError>> + Send + 'static,
    R: Stream<Item = Result<RecordBatch, SourceError>> + Send + 'static,
{
    let nkeys = cfg.key_columns.len();
    let ncompare = cfg.compare_columns.len();
    let normalizer = TypeNormalizer::new(cfg.tolerance.clone());
    let stats = cfg.stats.clone();
    let mut left_cur = BatchCursor::new(Box::pin(left), nkeys, ncompare);
    let mut right_cur = BatchCursor::new(Box::pin(right), nkeys, ncompare);

    let mut next_row_index = cfg.start_row_index;

    let mut left_row = match left_cur.next_row().await {
        Some(Ok(r)) => Some(r),
        Some(Err(e)) => return Err(e),
        None => None,
    };
    let mut right_row = match right_cur.next_row().await {
        Some(Ok(r)) => Some(r),
        Some(Err(e)) => return Err(e),
        None => None,
    };

    let make_missing = |row: &Row, diff_type: DiffType, row_index: u64| -> DiffRecord {
        let json = serde_json::to_value(&row.values).unwrap_or(serde_json::Value::Null);
        let (left, right, explanation) = match diff_type {
            DiffType::MissingRight => (
                Some(Value::Json(json)),
                None,
                "row present in source but missing on target".to_string(),
            ),
            _ => (
                None,
                Some(Value::Json(json)),
                "row present in target but missing in source".to_string(),
            ),
        };
        DiffRecord {
            partition_id: cfg.partition_id,
            key: row.key.clone(),
            column: None,
            left,
            right,
            diff_type,
            explanation,
            severity: Severity::Error,
            row_index,
        }
    };

    loop {
        match (left_row.take(), right_row.take()) {
            (None, None) => break,
            (Some(l), None) => {
                if let Some(st) = &stats {
                    st.missing_right.fetch_add(1, Ordering::Relaxed);
                }
                let rec = make_missing(&l, DiffType::MissingRight, next_row_index);
                next_row_index += 1;
                if !send_record(&tx, rec).await {
                    return Ok(());
                }
                left_row = match left_cur.next_row().await {
                    Some(Ok(r)) => Some(r),
                    Some(Err(e)) => return Err(e),
                    None => None,
                };
            }
            (None, Some(r)) => {
                if let Some(st) = &stats {
                    st.missing_left.fetch_add(1, Ordering::Relaxed);
                }
                let rec = make_missing(&r, DiffType::MissingLeft, next_row_index);
                next_row_index += 1;
                if !send_record(&tx, rec).await {
                    return Ok(());
                }
                right_row = match right_cur.next_row().await {
                    Some(Ok(r)) => Some(r),
                    Some(Err(e)) => return Err(e),
                    None => None,
                };
            }
            (Some(l), Some(r)) => match l.key.cmp(&r.key) {
                std::cmp::Ordering::Less => {
                    if let Some(st) = &stats {
                        st.missing_right.fetch_add(1, Ordering::Relaxed);
                    }
                    let rec = make_missing(&l, DiffType::MissingRight, next_row_index);
                    next_row_index += 1;
                    if !send_record(&tx, rec).await {
                        return Ok(());
                    }
                    left_row = match left_cur.next_row().await {
                        Some(Ok(r)) => Some(r),
                        Some(Err(e)) => return Err(e),
                        None => None,
                    };
                    right_row = Some(r);
                }
                std::cmp::Ordering::Greater => {
                    if let Some(st) = &stats {
                        st.missing_left.fetch_add(1, Ordering::Relaxed);
                    }
                    let rec = make_missing(&r, DiffType::MissingLeft, next_row_index);
                    next_row_index += 1;
                    if !send_record(&tx, rec).await {
                        return Ok(());
                    }
                    right_row = match right_cur.next_row().await {
                        Some(Ok(r)) => Some(r),
                        Some(Err(e)) => return Err(e),
                        None => None,
                    };
                    left_row = Some(l);
                }
                std::cmp::Ordering::Equal => {
                    let key = l.key.clone();
                    let (mut lgroup, lnext) =
                        collect_group(&mut left_cur, l, &key, cfg.max_group_size).await?;
                    let (mut rgroup, rnext) =
                        collect_group(&mut right_cur, r, &key, cfg.max_group_size).await?;
                    left_row = lnext;
                    right_row = rnext;

                    if lgroup.overflowed || rgroup.overflowed {
                        let lhash = group_hash(&mut lgroup);
                        let rhash = group_hash(&mut rgroup);
                        let matched = lgroup.count == rgroup.count && lhash == rhash;
                        if let Some(st) = &stats {
                            if matched {
                                st.matched_rows.fetch_add(lgroup.count, Ordering::Relaxed);
                            } else {
                                st.changed_rows
                                    .fetch_add(lgroup.count.max(rgroup.count), Ordering::Relaxed);
                            }
                        }
                        let explanation = if matched {
                            format!(
                                "duplicate key group ({} rows vs {} rows) exceeds max_group_size {}; \
                                 compared by multiset hash: match",
                                lgroup.count, rgroup.count, cfg.max_group_size
                            )
                        } else {
                            format!(
                                "duplicate key group ({} rows vs {} rows) exceeds max_group_size {}; \
                                 multiset hash mismatch",
                                lgroup.count, rgroup.count, cfg.max_group_size
                            )
                        };
                        let rec = DiffRecord {
                            partition_id: cfg.partition_id,
                            key: key.clone(),
                            column: None,
                            left: None,
                            right: None,
                            diff_type: DiffType::DuplicateMismatch,
                            explanation,
                            severity: if matched {
                                Severity::Warning
                            } else {
                                Severity::Error
                            },
                            row_index: next_row_index,
                        };
                        next_row_index += 1;
                        if !send_record(&tx, rec).await {
                            return Ok(());
                        }
                        continue;
                    }

                    if lgroup.rows.len() == 1 && rgroup.rows.len() == 1 {
                        let lrow = &lgroup.rows[0];
                        let rrow = &rgroup.rows[0];
                        let mut any_diff = false;
                        for i in 0..ncompare {
                            let lv = &lrow.values[i];
                            let rv = &rrow.values[i];
                            let res = normalizer.compare(lv, rv);
                            let (diff_type, explanation) = match res {
                                DiffResult::Equal => continue,
                                DiffResult::Different { explanation } => {
                                    any_diff = true;
                                    (DiffType::Changed, explanation)
                                }
                                DiffResult::TypeMismatch { explanation } => {
                                    any_diff = true;
                                    (DiffType::TypeMismatch, explanation)
                                }
                            };
                            let rec = DiffRecord {
                                partition_id: cfg.partition_id,
                                key: key.clone(),
                                column: Some(cfg.compare_columns[i].clone()),
                                left: Some(lv.clone()),
                                right: Some(rv.clone()),
                                diff_type,
                                explanation,
                                severity: Severity::Error,
                                row_index: next_row_index,
                            };
                            next_row_index += 1;
                            if !send_record(&tx, rec).await {
                                return Ok(());
                            }
                        }
                        if let Some(st) = &stats {
                            if any_diff {
                                st.changed_rows.fetch_add(1, Ordering::Relaxed);
                            } else {
                                st.matched_rows.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                    } else {
                        // Duplicate key groups: compare multisets row by row.
                        let mut lrows: Vec<(String, Row)> = lgroup
                            .rows
                            .into_iter()
                            .map(|r| (row_canonical(&r), r))
                            .collect();
                        let mut rrows: Vec<(String, Row)> = rgroup
                            .rows
                            .into_iter()
                            .map(|r| (row_canonical(&r), r))
                            .collect();
                        lrows.sort_by(|a, b| a.0.cmp(&b.0));
                        rrows.sort_by(|a, b| a.0.cmp(&b.0));
                        let (mut i, mut j) = (0usize, 0usize);
                        let mut matched_count = 0u64;
                        let mut changed_count = 0u64;
                        while i < lrows.len() || j < rrows.len() {
                            let cmp = match (lrows.get(i), rrows.get(j)) {
                                (Some(a), Some(b)) => a.0.cmp(&b.0),
                                (Some(_), None) => std::cmp::Ordering::Less,
                                (None, Some(_)) => std::cmp::Ordering::Greater,
                                (None, None) => break,
                            };
                            match cmp {
                                std::cmp::Ordering::Equal => {
                                    matched_count += 1;
                                    i += 1;
                                    j += 1;
                                }
                                std::cmp::Ordering::Less => {
                                    changed_count += 1;
                                    let (_, row) = &lrows[i];
                                    let rec = DiffRecord {
                                        partition_id: cfg.partition_id,
                                        key: key.clone(),
                                        column: None,
                                        left: Some(Value::Json(
                                            serde_json::to_value(&row.values).unwrap_or_default(),
                                        )),
                                        right: None,
                                        diff_type: DiffType::DuplicateMismatch,
                                        explanation: format!(
                                            "duplicate key group ({} vs {} rows): source row has no matching target row",
                                            lgroup.count, rgroup.count
                                        ),
                                        severity: Severity::Error,
                                        row_index: next_row_index,
                                    };
                                    next_row_index += 1;
                                    if !send_record(&tx, rec).await {
                                        return Ok(());
                                    }
                                    i += 1;
                                }
                                std::cmp::Ordering::Greater => {
                                    changed_count += 1;
                                    let (_, row) = &rrows[j];
                                    let rec = DiffRecord {
                                        partition_id: cfg.partition_id,
                                        key: key.clone(),
                                        column: None,
                                        left: None,
                                        right: Some(Value::Json(
                                            serde_json::to_value(&row.values).unwrap_or_default(),
                                        )),
                                        diff_type: DiffType::DuplicateMismatch,
                                        explanation: format!(
                                            "duplicate key group ({} vs {} rows): target row has no matching source row",
                                            lgroup.count, rgroup.count
                                        ),
                                        severity: Severity::Error,
                                        row_index: next_row_index,
                                    };
                                    next_row_index += 1;
                                    if !send_record(&tx, rec).await {
                                        return Ok(());
                                    }
                                    j += 1;
                                }
                            }
                        }
                        if let Some(st) = &stats {
                            st.matched_rows.fetch_add(matched_count, Ordering::Relaxed);
                            st.changed_rows.fetch_add(changed_count, Ordering::Relaxed);
                        }
                    }
                }
            },
        }
    }
    Ok(())
}

/// Merge two key-sorted streams of `RecordBatch`es into a stream of diffs.
///
/// The batch schema must be: key columns first (in key order), then compare
/// columns (in compare order).
pub fn merge_join<L, R>(
    left: L,
    right: R,
    cfg: MergeJoinConfig,
) -> BoxStream<'static, Result<DiffRecord, SourceError>>
where
    L: Stream<Item = Result<RecordBatch, SourceError>> + Send + 'static,
    R: Stream<Item = Result<RecordBatch, SourceError>> + Send + 'static,
{
    let (tx, rx) = mpsc::channel(cfg.channel_capacity.max(1));
    tokio::spawn(async move {
        if let Err(e) = run_merge_join(left, right, cfg, tx.clone()).await {
            let _ = tx.send(Err(e)).await;
        }
    });
    Box::pin(ReceiverStream::new(rx))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::arrow_util::batch_from_rows;
    use futures::stream;

    fn batch(rows: Vec<Vec<Value>>) -> RecordBatch {
        let names = vec!["id".to_string(), "name".to_string(), "f".to_string()];
        batch_from_rows(&names, &rows).unwrap()
    }

    fn cfg(max_group_size: usize) -> MergeJoinConfig {
        let mut c = MergeJoinConfig::new(
            0,
            vec!["id".to_string()],
            vec!["name".to_string(), "f".to_string()],
            Tolerance::default(),
        );
        c.max_group_size = max_group_size;
        c
    }

    fn stream_of(
        batches: Vec<RecordBatch>,
    ) -> impl Stream<Item = Result<RecordBatch, SourceError>> {
        stream::iter(batches.into_iter().map(Ok))
    }

    async fn collect(
        left: Vec<RecordBatch>,
        right: Vec<RecordBatch>,
        c: MergeJoinConfig,
    ) -> Vec<DiffRecord> {
        merge_join(stream_of(left), stream_of(right), c)
            .map(|r| r.unwrap())
            .collect()
            .await
    }

    #[tokio::test]
    async fn merge_join_basic_changes_and_missing() {
        let left = vec![batch(vec![
            vec![Value::Int(1), Value::String("a".into()), Value::Float(1.0)],
            vec![Value::Int(2), Value::String("b".into()), Value::Float(1.0)],
            vec![Value::Int(3), Value::String("c".into()), Value::Float(1.0)],
        ])];
        let right = vec![batch(vec![
            vec![Value::Int(1), Value::String("a".into()), Value::Float(1.0)],
            vec![Value::Int(2), Value::String("B".into()), Value::Float(1.0)],
            vec![Value::Int(4), Value::String("d".into()), Value::Float(1.0)],
        ])];
        let diffs = collect(left, right, cfg(100)).await;
        assert_eq!(diffs.len(), 3);
        assert_eq!(diffs[0].diff_type, DiffType::Changed);
        assert_eq!(diffs[0].key, vec![KeyValue::Int(2)]);
        assert_eq!(diffs[0].column.as_deref(), Some("name"));
        assert_eq!(diffs[1].diff_type, DiffType::MissingRight);
        assert_eq!(diffs[1].key, vec![KeyValue::Int(3)]);
        assert_eq!(diffs[2].diff_type, DiffType::MissingLeft);
        assert_eq!(diffs[2].key, vec![KeyValue::Int(4)]);
    }

    #[tokio::test]
    async fn merge_join_tolerance_suppresses_diff() {
        let left = vec![batch(vec![vec![
            Value::Int(1),
            Value::String("a".into()),
            Value::Float(1.0),
        ]])];
        let right = vec![batch(vec![vec![
            Value::Int(1),
            Value::String("a".into()),
            Value::Float(1.0 + 1e-9),
        ]])];
        let diffs = collect(left, right, cfg(100)).await;
        assert!(diffs.is_empty());
    }

    #[tokio::test]
    async fn merge_join_empty_left_all_missing_left() {
        let right = vec![batch(vec![
            vec![Value::Int(1), Value::String("a".into()), Value::Float(1.0)],
            vec![Value::Int(2), Value::String("b".into()), Value::Float(1.0)],
            vec![Value::Int(3), Value::String("c".into()), Value::Float(1.0)],
        ])];
        let diffs = collect(vec![], right, cfg(100)).await;
        assert_eq!(diffs.len(), 3);
        assert!(diffs.iter().all(|d| d.diff_type == DiffType::MissingLeft));
    }

    #[tokio::test]
    async fn merge_join_empty_right_all_missing_right() {
        let left = vec![batch(vec![vec![
            Value::Int(1),
            Value::String("a".into()),
            Value::Float(1.0),
        ]])];
        let diffs = collect(left, vec![], cfg(100)).await;
        assert_eq!(diffs.len(), 1);
        assert_eq!(diffs[0].diff_type, DiffType::MissingRight);
    }

    #[tokio::test]
    async fn merge_join_multiple_batches() {
        let left_rows: Vec<_> = (1..=10)
            .map(|i| {
                vec![
                    Value::Int(i),
                    Value::String(format!("n{i}")),
                    Value::Float(1.0),
                ]
            })
            .collect();
        let right_rows: Vec<_> = (1..=10)
            .map(|i| {
                vec![
                    Value::Int(i),
                    Value::String(format!("n{i}")),
                    Value::Float(1.0),
                ]
            })
            .collect();
        let left_batches: Vec<_> = left_rows.chunks(3).map(|c| batch(c.to_vec())).collect();
        let right_batches: Vec<_> = right_rows.chunks(4).map(|c| batch(c.to_vec())).collect();
        let diffs = collect(left_batches, right_batches, cfg(100)).await;
        assert!(diffs.is_empty());
    }

    #[tokio::test]
    async fn merge_join_duplicate_group_mismatch() {
        let left = vec![batch(vec![
            vec![
                Value::Int(5),
                Value::String("dup-a".into()),
                Value::Float(1.0),
            ],
            vec![
                Value::Int(5),
                Value::String("dup-b".into()),
                Value::Float(1.0),
            ],
        ])];
        let right = vec![batch(vec![
            vec![
                Value::Int(5),
                Value::String("dup-a".into()),
                Value::Float(1.0),
            ],
            vec![
                Value::Int(5),
                Value::String("dup-c".into()),
                Value::Float(1.0),
            ],
        ])];
        let diffs = collect(left, right, cfg(100)).await;
        assert_eq!(diffs.len(), 2);
        assert!(diffs
            .iter()
            .all(|d| d.diff_type == DiffType::DuplicateMismatch));
        assert!(diffs.iter().all(|d| d.key == vec![KeyValue::Int(5)]));
        assert!(diffs.iter().any(|d| d.left.is_some()));
        assert!(diffs.iter().any(|d| d.right.is_some()));
    }

    #[tokio::test]
    async fn merge_join_duplicate_groups_equal() {
        let rows = vec![
            vec![Value::Int(5), Value::String("a".into()), Value::Float(1.0)],
            vec![Value::Int(5), Value::String("b".into()), Value::Float(1.0)],
        ];
        let diffs = collect(vec![batch(rows.clone())], vec![batch(rows)], cfg(100)).await;
        assert!(diffs.is_empty());
    }

    #[tokio::test]
    async fn merge_join_overflow_group_uses_hash_warning() {
        let rows = vec![
            vec![Value::Int(5), Value::String("a".into()), Value::Float(1.0)],
            vec![Value::Int(5), Value::String("b".into()), Value::Float(1.0)],
            vec![Value::Int(5), Value::String("c".into()), Value::Float(1.0)],
        ];
        let diffs = collect(vec![batch(rows.clone())], vec![batch(rows)], cfg(2)).await;
        assert_eq!(diffs.len(), 1);
        assert_eq!(diffs[0].severity, Severity::Warning);
        assert_eq!(diffs[0].diff_type, DiffType::DuplicateMismatch);
    }

    #[tokio::test]
    async fn merge_join_type_mismatch() {
        let names = vec!["id".to_string(), "v".to_string()];
        let left = batch_from_rows(&names, &[vec![Value::Int(1), Value::Int(10)]]).unwrap();
        let right = batch_from_rows(&names, &[vec![Value::Int(1), Value::Bool(true)]]).unwrap();
        let c = MergeJoinConfig::new(0, vec!["id".into()], vec!["v".into()], Tolerance::default());
        let diffs = collect(vec![left], vec![right], c).await;
        assert_eq!(diffs.len(), 1);
        assert_eq!(diffs[0].diff_type, DiffType::TypeMismatch);
    }
}
