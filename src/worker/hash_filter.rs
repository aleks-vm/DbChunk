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
    let count_left = source.count(source_table, range, key).await?;
    let count_right = target.count(target_table, range, key).await?;
    if count_left != count_right {
        return Ok(HashResult::Mismatch);
    }
    let hash_left = match source.hash(source_table, range, key, cols).await {
        Ok(h) => h,
        Err(SourceError::HashUnsupported(reason)) | Err(SourceError::Unsupported(reason)) => {
            return Ok(HashResult::Unsupported(reason))
        }
        Err(e) => return Err(e),
    };
    let hash_right = match target.hash(target_table, range, key, cols).await {
        Ok(h) => h,
        Err(SourceError::HashUnsupported(reason)) | Err(SourceError::Unsupported(reason)) => {
            return Ok(HashResult::Unsupported(reason))
        }
        Err(e) => return Err(e),
    };
    if hash_left == hash_right {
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
