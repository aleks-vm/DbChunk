//! Partitioner (Phase 7): auto (integer ranges + quantile rebalance), explicit
//! ranges, or a single partition.

use std::cmp::Ordering;

use chrono::{DateTime, Utc};

use crate::diff::KeyValue;
use crate::plan::{Partition, PartitionStrategy};
use crate::source::{ColumnRef, KeyRange, Source, SourceError, TableRef};

pub struct Partitioner;

impl Partitioner {
    #[allow(clippy::too_many_arguments)]
    pub async fn plan(
        source: &dyn Source,
        target: &dyn Source,
        source_table: &TableRef,
        target_table: &TableRef,
        key: &[ColumnRef],
        strategy: PartitionStrategy,
        count: usize,
        boundaries: &[KeyValue],
    ) -> Result<Vec<Partition>, SourceError> {
        if key.is_empty() {
            return Err(SourceError::Config("key must not be empty".into()));
        }
        let count_left = source.count(source_table, None, key).await?;
        let count_right = target.count(target_table, None, key).await?;
        if count_left == 0 && count_right == 0 {
            return Ok(Vec::new());
        }
        let minmax_left = if count_left > 0 {
            Some(source.minmax(source_table, key).await?)
        } else {
            None
        };
        let minmax_right = if count_right > 0 {
            Some(target.minmax(target_table, key).await?)
        } else {
            None
        };
        let min = match (&minmax_left, &minmax_right) {
            (Some((l, _)), Some((r, _))) => min_key(l, r),
            (Some((l, _)), None) => l.clone(),
            (None, Some((r, _))) => r.clone(),
            (None, None) => return Ok(Vec::new()),
        };
        let max = match (&minmax_left, &minmax_right) {
            (Some((_, l)), Some((_, r))) => max_key(l, r),
            (Some((_, l)), None) => l.clone(),
            (None, Some((_, r))) => r.clone(),
            (None, None) => return Ok(Vec::new()),
        };

        let mut partitions = match strategy {
            PartitionStrategy::None => vec![Partition::inclusive(0, min.clone(), max.clone())],
            PartitionStrategy::Ranges => {
                if boundaries.len() < 2 {
                    return Err(SourceError::Config(
                        "ranges strategy requires at least 2 boundaries".into(),
                    ));
                }
                let normalized = normalize_boundaries(boundaries, &min)?;
                plan_ranges(&min, &max, &normalized)?
            }
            PartitionStrategy::Auto => {
                let mut parts = equal_partitions(&min, &max, count.max(1))?;
                // For non-numeric keys equal_partitions falls back to a single
                // partition; try quantiles instead.
                if parts.len() <= 1 && !matches!(min, KeyValue::Int(_)) {
                    if let Ok(q) = source.quantiles(source_table, key, count.max(1)).await {
                        let qparts = from_boundaries(&min, &max, q);
                        if !qparts.is_empty() {
                            parts = qparts;
                        }
                    }
                }
                // Skew check: if any partition holds > 50% of rows on either side,
                // rebuild boundaries from NTILE quantiles.
                let skewed = is_skewed(source, source_table, key, &parts, count_left).await?
                    || is_skewed(target, target_table, key, &parts, count_right).await?;
                if skewed {
                    let q_result = if count_left > 0 {
                        source.quantiles(source_table, key, count.max(1)).await
                    } else {
                        target.quantiles(target_table, key, count.max(1)).await
                    };
                    if let Ok(q) = q_result {
                        let qparts = from_boundaries(&min, &max, q);
                        if !qparts.is_empty() {
                            parts = qparts;
                        }
                    }
                }
                parts
            }
        };
        for (i, p) in partitions.iter_mut().enumerate() {
            p.id = i as u32;
        }
        Ok(partitions)
    }
}

fn min_key(a: &KeyValue, b: &KeyValue) -> KeyValue {
    if a.cmp(b) == Ordering::Greater {
        b.clone()
    } else {
        a.clone()
    }
}

fn max_key(a: &KeyValue, b: &KeyValue) -> KeyValue {
    if a.cmp(b) == Ordering::Less {
        b.clone()
    } else {
        a.clone()
    }
}

/// Plan boundaries are deserialized from YAML without key-column context, so
/// strings can represent integer/timestamp/bytes boundaries. Convert them to
/// the key column's concrete type using the discovered `min` key value and
/// reject mismatched boundary types early.
fn normalize_boundaries(
    boundaries: &[KeyValue],
    like: &KeyValue,
) -> Result<Vec<KeyValue>, SourceError> {
    boundaries
        .iter()
        .map(|boundary| normalize_boundary(boundary, like))
        .collect()
}

fn normalize_boundary(boundary: &KeyValue, like: &KeyValue) -> Result<KeyValue, SourceError> {
    match (boundary, like) {
        (KeyValue::Int(v), KeyValue::Int(_)) => Ok(KeyValue::Int(*v)),
        (KeyValue::String(s), KeyValue::String(_)) => Ok(KeyValue::String(s.clone())),
        (KeyValue::Timestamp(v), KeyValue::Timestamp(_)) => Ok(KeyValue::Timestamp(*v)),
        (KeyValue::Bytes(v), KeyValue::Bytes(_)) => Ok(KeyValue::Bytes(v.clone())),
        (KeyValue::String(s), KeyValue::Int(_))
        | (KeyValue::String(s), KeyValue::Timestamp(_))
        | (KeyValue::String(s), KeyValue::Bytes(_)) => {
            KeyValue::parse_boundary(s, like).map_err(SourceError::Config)
        }
        _ => Err(SourceError::Config(format!(
            "partition boundary {boundary} does not match the key column type"
        ))),
    }
}

fn plan_ranges(
    min: &KeyValue,
    max: &KeyValue,
    boundaries: &[KeyValue],
) -> Result<Vec<Partition>, SourceError> {
    if boundaries.len() < 2 {
        return Err(SourceError::Config(
            "ranges strategy requires at least 2 boundaries".into(),
        ));
    }
    for w in boundaries.windows(2) {
        if w[0] >= w[1] {
            return Err(SourceError::Config(
                "partitioning.boundaries must be strictly increasing".into(),
            ));
        }
    }
    let filtered: Vec<KeyValue> = boundaries
        .iter()
        .filter(|b| (*b).cmp(min) != Ordering::Less && (*b).cmp(max) != Ordering::Greater)
        .cloned()
        .collect();
    let mut out = Vec::new();
    let mut id = 0u32;
    if filtered.is_empty() {
        out.push(Partition::inclusive(id, min.clone(), max.clone()));
        return Ok(out);
    }
    if min < &filtered[0] {
        out.push(Partition::new(id, min.clone(), filtered[0].clone()));
        id += 1;
    }
    for w in filtered.windows(2) {
        if w[0] == w[1] {
            continue;
        }
        out.push(Partition::new(id, w[0].clone(), w[1].clone()));
        id += 1;
    }
    let last = filtered.last().unwrap().clone();
    if max == &last {
        // The previous window ended exclusively at `last`; add a degenerate
        // partition that captures rows whose key equals `max`.
        out.push(Partition::inclusive(id, last.clone(), max.clone()));
    } else if max > &last {
        out.push(Partition::inclusive(id, last, max.clone()));
    }
    Ok(out)
}

fn from_boundaries(
    min: &KeyValue,
    max: &KeyValue,
    mut boundaries: Vec<KeyValue>,
) -> Vec<Partition> {
    boundaries.retain(|b| b.cmp(min) == Ordering::Greater && b.cmp(max) == Ordering::Less);
    boundaries.sort();
    boundaries.dedup();
    let mut out = Vec::new();
    let mut id = 0u32;
    let mut start = min.clone();
    for b in boundaries {
        if b == start {
            continue;
        }
        out.push(Partition::new(id, start.clone(), b.clone()));
        id += 1;
        start = b;
    }
    out.push(Partition::inclusive(id, start, max.clone()));
    out
}

fn equal_partitions(
    min: &KeyValue,
    max: &KeyValue,
    count: usize,
) -> Result<Vec<Partition>, SourceError> {
    match (min, max) {
        (KeyValue::Int(lo), KeyValue::Int(hi)) => Ok(split_i64(*lo, *hi, count)),
        (KeyValue::Timestamp(lo), KeyValue::Timestamp(hi)) => {
            let l = lo.timestamp_micros();
            let h = hi.timestamp_micros();
            split_timestamps(l, h, count)
        }
        _ => Ok(vec![Partition::inclusive(0, min.clone(), max.clone())]),
    }
}

fn split_i64(lo: i64, hi: i64, count: usize) -> Vec<Partition> {
    if lo > hi {
        return Vec::new();
    }
    if lo == hi || count <= 1 {
        return vec![Partition::inclusive(
            0,
            KeyValue::Int(lo),
            KeyValue::Int(hi),
        )];
    }
    let span = hi as i128 - lo as i128 + 1;
    let n = (count as i128).min(span);
    let step = (span + n - 1) / n;
    let mut out = Vec::new();
    let mut id = 0u32;
    let mut start = lo as i128;
    while start <= hi as i128 {
        let next = start + step;
        if next > hi as i128 {
            out.push(Partition::inclusive(
                id,
                KeyValue::Int(start as i64),
                KeyValue::Int(hi),
            ));
            break;
        }
        out.push(Partition::new(
            id,
            KeyValue::Int(start as i64),
            KeyValue::Int(next as i64),
        ));
        id += 1;
        start = next;
    }
    out
}

fn split_timestamps(lo: i64, hi: i64, count: usize) -> Result<Vec<Partition>, SourceError> {
    if lo > hi {
        return Ok(Vec::new());
    }
    let ts = |us: i64| -> Result<KeyValue, SourceError> {
        DateTime::<Utc>::from_timestamp_micros(us)
            .map(KeyValue::Timestamp)
            .ok_or_else(|| SourceError::Codec("timestamp out of range".into()))
    };
    if lo == hi || count <= 1 {
        return Ok(vec![Partition::inclusive(0, ts(lo)?, ts(hi)?)]);
    }
    let span = hi as i128 - lo as i128 + 1;
    let n = (count as i128).min(span);
    let step = (span + n - 1) / n;
    let mut out = Vec::new();
    let mut id = 0u32;
    let mut start = lo as i128;
    while start <= hi as i128 {
        let next = start + step;
        if next > hi as i128 {
            out.push(Partition::inclusive(id, ts(start as i64)?, ts(hi)?));
            break;
        }
        out.push(Partition::new(id, ts(start as i64)?, ts(next as i64)?));
        id += 1;
        start = next;
    }
    Ok(out)
}

pub fn partition_range(p: &Partition) -> KeyRange {
    KeyRange {
        from: Some(p.from.clone()),
        to: Some(p.to.clone()),
        inclusive_from: true,
        inclusive_to: p.inclusive_to,
    }
}

async fn is_skewed(
    source: &dyn Source,
    table: &TableRef,
    key: &[ColumnRef],
    parts: &[Partition],
    total: u64,
) -> Result<bool, SourceError> {
    if total == 0 || parts.len() <= 1 {
        return Ok(false);
    }
    for p in parts {
        let range = partition_range(p);
        let c = source.count(table, Some(&range), key).await?;
        if c * 2 > total {
            return Ok(true);
        }
    }
    Ok(false)
}
