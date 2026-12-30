//! SQL-side hash filter (Phase 10). Only a probabilistic "skip" signal for
//! fast mode; never used for the final verdict in strict mode.

use crate::source::{ColumnRef, KeyRange, Source, SourceError, TableRef};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HashResult {
    Match,
    Mismatch,
    Unsupported(String),
}

/// Compare `(COUNT(*), aggregate_hash)` of a key range on both sides.
pub async fn check(
    source: &dyn Source,
    target: &dyn Source,
    source_table: &TableRef,
    target_table: &TableRef,
    range: Option<&KeyRange>,
    key: &[ColumnRef],
    cols: &[ColumnRef],
) -> Result<HashResult, SourceError> {
    let (count_left, hash_left) = match source.count_and_hash(source_table, range, key, cols).await
    {
        Ok(v) => v,
        Err(SourceError::HashUnsupported(reason)) | Err(SourceError::Unsupported(reason)) => {
            return Ok(HashResult::Unsupported(reason))
        }
        Err(e) => return Err(e),
    };
    let (count_right, hash_right) =
        match target.count_and_hash(target_table, range, key, cols).await {
            Ok(v) => v,
            Err(SourceError::HashUnsupported(reason)) | Err(SourceError::Unsupported(reason)) => {
                return Ok(HashResult::Unsupported(reason))
            }
            Err(e) => return Err(e),
        };
    if count_left == count_right && hash_left == hash_right {
        Ok(HashResult::Match)
    } else {
        Ok(HashResult::Mismatch)
    }
}

/// Whole-table precheck (`COUNT + hash`).
pub async fn precheck(
    source: &dyn Source,
    target: &dyn Source,
    source_table: &TableRef,
    target_table: &TableRef,
    key: &[ColumnRef],
    cols: &[ColumnRef],
) -> Result<HashResult, SourceError> {
    check(source, target, source_table, target_table, None, key, cols).await
}
