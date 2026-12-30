pub mod mysql;
pub mod postgres;

use arrow_array::RecordBatch;
use async_trait::async_trait;
use futures::stream::BoxStream;
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::arrow_util::value_at;
use crate::diff::{KeyValue, Value};
use crate::normalize::canonical_json;

pub type ColumnRef = String;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableRef {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema: Option<String>,
    pub table: String,
}

impl TableRef {
    pub fn new(table: impl Into<String>, schema: Option<String>) -> Self {
        Self {
            schema,
            table: table.into(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnMeta {
    pub name: String,
    pub data_type: String,
    pub nullable: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableMeta {
    pub columns: Vec<ColumnMeta>,
    pub primary_key: Vec<String>,
}

impl TableMeta {
    pub fn column_names(&self) -> Vec<String> {
        self.columns.iter().map(|c| c.name.clone()).collect()
    }

    pub fn column_type(&self, name: &str) -> Option<&str> {
        self.columns
            .iter()
            .find(|c| c.name == name)
            .map(|c| c.data_type.as_str())
    }

    pub fn has_column(&self, name: &str) -> bool {
        self.columns.iter().any(|c| c.name == name)
    }
}

/// Key range with optional bounds. Defaults to `[from, to)`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct KeyRange {
    pub from: Option<KeyValue>,
    pub to: Option<KeyValue>,
    pub inclusive_from: bool,
    pub inclusive_to: bool,
}

impl KeyRange {
    pub fn unbounded() -> Self {
        Self::default()
    }

    pub fn new(from: KeyValue, to: KeyValue) -> Self {
        Self {
            from: Some(from),
            to: Some(to),
            inclusive_from: true,
            inclusive_to: false,
        }
    }

    pub fn inclusive(from: KeyValue, to: KeyValue) -> Self {
        Self {
            from: Some(from),
            to: Some(to),
            inclusive_from: true,
            inclusive_to: true,
        }
    }

    pub fn is_unbounded(&self) -> bool {
        self.from.is_none() && self.to.is_none()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Dialect {
    Postgres,
    MySql,
    Sqlite,
    Mssql,
    Snowflake,
    BigQuery,
    DuckDb,
}

#[derive(Debug, thiserror::Error)]
pub enum SourceError {
    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),
    #[error("configuration error: {0}")]
    Config(String),
    #[error("unsupported: {0}")]
    Unsupported(String),
    #[error("codec error: {0}")]
    Codec(String),
    #[error("hash function unsupported: {0}")]
    HashUnsupported(String),
    #[error("io error: {0}")]
    Io(String),
    #[error("query timed out: {0}")]
    Timeout(String),
    #[error("cancelled")]
    Cancelled,
}

#[async_trait]
pub trait Source: Send + Sync {
    async fn metadata(&self, table: &TableRef) -> Result<TableMeta, SourceError>;

    async fn count(
        &self,
        table: &TableRef,
        range: Option<&KeyRange>,
        key: &[ColumnRef],
    ) -> Result<u64, SourceError>;

    async fn minmax(
        &self,
        table: &TableRef,
        key: &[ColumnRef],
    ) -> Result<(KeyValue, KeyValue), SourceError>;

    /// Return `buckets - 1` quantile boundary values (minimum value of each
    /// bucket after the first), used by the partitioner to rebalance skew.
    async fn quantiles(
        &self,
        table: &TableRef,
        key: &[ColumnRef],
        buckets: usize,
    ) -> Result<Vec<KeyValue>, SourceError> {
        let _ = (table, key, buckets);
        Err(SourceError::Unsupported(
            "quantiles are not supported by this source".to_string(),
        ))
    }

    async fn hash(
        &self,
        table: &TableRef,
        range: Option<&KeyRange>,
        key: &[ColumnRef],
        cols: &[ColumnRef],
    ) -> Result<u128, SourceError>;

    /// Combined `(count, hash)` for a range. Sources with a native single-pass
    /// implementation should override this to halve round-trips in fast mode
    /// and precheck.
    async fn count_and_hash(
        &self,
        table: &TableRef,
        range: Option<&KeyRange>,
        key: &[ColumnRef],
        cols: &[ColumnRef],
    ) -> Result<(u64, u128), SourceError> {
        let count = self.count(table, range, key).await?;
        let hash = self.hash(table, range, key, cols).await?;
        Ok((count, hash))
    }

    async fn stream_range(
        &self,
        table: &TableRef,
        range: Option<&KeyRange>,
        key: &[ColumnRef],
        cols: &[ColumnRef],
        batch_size: usize,
    ) -> Result<BoxStream<'static, Result<RecordBatch, SourceError>>, SourceError>;

    fn sql_dialect(&self) -> Dialect;

    /// Whether the source supports a streaming cursor (or equivalent) for
    /// `stream_range`. Sources returning `false` must still implement
    /// `stream_range`, typically via a LIMIT/OFFSET fallback.
    fn cursor_supported(&self) -> bool {
        true
    }

    /// Whether the leading key column is backed by an index.
    async fn has_index(&self, table: &TableRef, key: &[ColumnRef]) -> Result<bool, SourceError> {
        let _ = (table, key);
        Ok(true)
    }

    /// Count rows where any key column is NULL.
    async fn null_key_count(
        &self,
        table: &TableRef,
        key: &[ColumnRef],
    ) -> Result<u64, SourceError> {
        let _ = (table, key);
        Ok(0)
    }
}

// ---------------------------------------------------------------------------
// Portable row hash (cross-dialect fast-mode / precheck filtering)
// ---------------------------------------------------------------------------

fn hash_len_prefixed(hasher: &mut Sha256, bytes: &[u8]) {
    hasher.update((bytes.len() as u64).to_le_bytes());
    hasher.update(bytes);
}

fn hash_canonical_value(hasher: &mut Sha256, value: &Value) {
    match value {
        Value::Null => hasher.update([0u8]),
        Value::Bool(b) => hasher.update([1u8, u8::from(*b)]),
        Value::Int(i) => {
            hasher.update([2u8]);
            hasher.update(i.to_le_bytes());
        }
        Value::Float(f) => {
            hasher.update([3u8]);
            let canonical = if *f == 0.0 { 0.0 } else { *f };
            hasher.update(canonical.to_bits().to_le_bytes());
        }
        Value::Decimal(d) => {
            hasher.update([4u8]);
            let normalized = d.normalize();
            hasher.update(normalized.scale().to_le_bytes());
            hasher.update(normalized.mantissa().to_le_bytes());
        }
        Value::String(s) => {
            hasher.update([5u8]);
            hash_len_prefixed(hasher, s.as_bytes());
        }
        Value::Timestamp(ts) => {
            hasher.update([6u8]);
            hasher.update(ts.timestamp().to_le_bytes());
            hasher.update(ts.timestamp_subsec_nanos().to_le_bytes());
        }
        Value::NaiveTimestamp(ts) => {
            hasher.update([7u8]);
            let utc = ts.and_utc();
            hasher.update(utc.timestamp().to_le_bytes());
            hasher.update(utc.timestamp_subsec_nanos().to_le_bytes());
        }
        Value::Date(d) => {
            hasher.update([8u8]);
            hash_len_prefixed(hasher, d.to_string().as_bytes());
        }
        Value::Time(t) => {
            hasher.update([9u8]);
            hash_len_prefixed(hasher, t.to_string().as_bytes());
        }
        Value::Json(j) => {
            hasher.update([10u8]);
            hash_len_prefixed(hasher, canonical_json(j).as_bytes());
        }
        Value::Bytes(bytes) => {
            hasher.update([11u8]);
            hash_len_prefixed(hasher, bytes);
        }
    }
}

/// Compute a deterministic, dialect-independent multiset hash of all rows in a
/// range. Values are encoded canonically (normalized decimals, UTC timestamps)
/// and each row contributes a 128-bit SHA-256 prefix summed modulo 2^128, so
/// the result is independent of row order. Used for cross-dialect fast mode and
/// prechecks; never used for the final strict verdict.
pub async fn portable_hash(
    source: &dyn Source,
    table: &TableRef,
    range: Option<&KeyRange>,
    key: &[ColumnRef],
    cols: &[ColumnRef],
) -> Result<u128, SourceError> {
    if key.is_empty() {
        return Err(SourceError::Config("key must not be empty".into()));
    }
    let mut projection: Vec<String> = key.to_vec();
    for c in cols {
        if !projection.contains(c) {
            projection.push(c.clone());
        }
    }
    let mut stream = source.stream_range(table, range, key, cols, 2048).await?;
    let mut accumulator: u128 = 0;
    while let Some(batch) = stream.next().await {
        let batch = batch?;
        let ncols = batch.num_columns();
        if ncols != projection.len() {
            return Err(SourceError::Codec(format!(
                "hash stream returned {ncols} columns, expected {}",
                projection.len()
            )));
        }
        for row in 0..batch.num_rows() {
            let mut hasher = Sha256::new();
            hasher.update((projection.len() as u64).to_le_bytes());
            for col in 0..ncols {
                let value = value_at(batch.column(col), row)?;
                hash_canonical_value(&mut hasher, &value);
            }
            let digest = hasher.finalize();
            let mut first16 = [0u8; 16];
            first16.copy_from_slice(&digest[..16]);
            accumulator = accumulator.wrapping_add(u128::from_be_bytes(first16));
        }
    }
    Ok(accumulator)
}
