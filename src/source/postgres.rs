use std::collections::HashMap;
use std::future::Future;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::RecordBatch;
use async_trait::async_trait;
use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, Utc};
use futures::stream::BoxStream;
use futures::StreamExt;
use rust_decimal::Decimal;
use sqlx::postgres::{PgArguments, PgConnectOptions, PgPoolOptions, PgRow};
use sqlx::{PgPool, Postgres, Row};
use tokio::sync::RwLock;
use tokio_stream::wrappers::ReceiverStream;
use tracing::warn;

use crate::arrow_util::batch_from_rows;
use crate::diff::{KeyValue, Value};
use crate::source::{
    ColumnMeta, ColumnRef, Dialect, KeyRange, Source, SourceError, TableMeta, TableRef,
};

/// Connection options for [`PgSource`].
#[derive(Debug, Clone)]
pub struct PgOptions {
    /// Server-side `statement_timeout` in milliseconds. `0` disables it, which
    /// is the default for streaming cursors.
    pub statement_timeout_ms: u64,
    /// Client-side timeout for aggregate queries (`count`, `minmax`, `hash`,
    /// `quantiles`). Does not affect streaming cursors.
    pub aggregate_timeout_ms: u64,
    /// Force the LIMIT/OFFSET pagination fallback instead of a cursor stream.
    pub cursor_fallback: bool,
}

impl Default for PgOptions {
    fn default() -> Self {
        Self {
            statement_timeout_ms: 0,
            aggregate_timeout_ms: 30_000,
            cursor_fallback: false,
        }
    }
}

type MetaCache = Arc<RwLock<HashMap<(Option<String>, String), TableMeta>>>;

/// PostgreSQL implementation of [`Source`].
#[derive(Clone)]
pub struct PgSource {
    pool: PgPool,
    options: PgOptions,
    meta_cache: MetaCache,
}

impl PgSource {
    pub async fn new(dsn: &str) -> Result<Self, SourceError> {
        Self::new_with_options(dsn, PgOptions::default()).await
    }

    pub async fn new_with_options(dsn: &str, options: PgOptions) -> Result<Self, SourceError> {
        let connect_options = PgConnectOptions::from_str(dsn)
            .map_err(SourceError::Database)?
            .options([(
                "statement_timeout",
                options.statement_timeout_ms.to_string(),
            )]);
        let pool = PgPoolOptions::new()
            .max_connections(16)
            .connect_with(connect_options)
            .await?;
        Ok(Self {
            pool,
            options,
            meta_cache: Arc::new(RwLock::new(HashMap::new())),
        })
    }

    pub fn from_pool(pool: PgPool) -> Self {
        Self {
            pool,
            options: PgOptions::default(),
            meta_cache: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    pub fn options(&self) -> &PgOptions {
        &self.options
    }

    /// Current session `statement_timeout` value (exposed for diagnostics).
    pub async fn statement_timeout(&self) -> Result<String, SourceError> {
        let v: String = sqlx::query_scalar("SHOW statement_timeout")
            .fetch_one(&self.pool)
            .await?;
        Ok(v)
    }

    async fn with_aggregate_timeout<F, T>(&self, label: &str, fut: F) -> Result<T, SourceError>
    where
        F: Future<Output = Result<T, SourceError>>,
    {
        let ms = self.options.aggregate_timeout_ms.max(1);
        match tokio::time::timeout(Duration::from_millis(ms), fut).await {
            Ok(result) => result,
            Err(_) => Err(SourceError::Timeout(format!(
                "{label} exceeded aggregate_timeout_ms={ms}"
            ))),
        }
    }

    fn table_sql(table: &TableRef) -> String {
        match &table.schema {
            Some(schema) => format!("{}.{}", qi(schema), qi(&table.table)),
            None => qi(&table.table),
        }
    }

    fn resolve_schema(table: &TableRef) -> Option<&str> {
        table.schema.as_deref()
    }
}

pub(crate) fn qi(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

fn is_text_type(data_type: &str) -> bool {
    matches!(
        data_type,
        "text" | "character varying" | "character" | "char" | "bpchar" | "citext" | "name"
    )
}

fn is_int_type(data_type: &str) -> bool {
    matches!(data_type, "smallint" | "integer" | "bigint")
}

fn collate_expr(meta: &TableMeta, col: &str) -> String {
    let q = qi(col);
    match meta.column_type(col) {
        Some(dt) if is_text_type(dt) => format!("{q} COLLATE \"C\""),
        _ => q,
    }
}

fn range_predicate(
    meta: &TableMeta,
    key: &[ColumnRef],
    range: &KeyRange,
    start_idx: usize,
) -> Result<(String, Vec<KeyValue>), SourceError> {
    let key_col = key
        .first()
        .ok_or_else(|| SourceError::Config("key must not be empty".into()))?;
    if !meta.has_column(key_col) {
        return Err(SourceError::Config(format!(
            "key column {key_col:?} not found in table"
        )));
    }
    let expr = collate_expr(meta, key_col);
    let mut parts = Vec::new();
    let mut binds = Vec::new();
    let mut idx = start_idx;
    if let Some(from) = &range.from {
        let op = if range.inclusive_from { ">=" } else { ">" };
        parts.push(format!("{expr} {op} ${idx}"));
        binds.push(from.clone());
        idx += 1;
    }
    if let Some(to) = &range.to {
        let op = if range.inclusive_to { "<=" } else { "<" };
        parts.push(format!("{expr} {op} ${idx}"));
        binds.push(to.clone());
    }
    let sql = if parts.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", parts.join(" AND "))
    };
    Ok((sql, binds))
}

fn bind_owned<'q>(
    query: sqlx::query::Query<'q, Postgres, PgArguments>,
    key: KeyValue,
) -> sqlx::query::Query<'q, Postgres, PgArguments> {
    match key {
        KeyValue::Int(v) => query.bind(v),
        KeyValue::String(v) => query.bind(v),
        KeyValue::Timestamp(v) => query.bind(v),
        KeyValue::Bytes(v) => query.bind(v),
    }
}

/// Parse the textual forms PostgreSQL emits for `timestamptz`: RFC3339,
/// `2024-01-01 00:00:00+00` (space + short offset), offsets with a colon or
/// compact `+0000`, optional fractional seconds, and naive text as UTC.
fn parse_timestamp_with_tz(s: &str) -> Option<DateTime<Utc>> {
    if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
        return Some(dt.with_timezone(&Utc));
    }
    for fmt in [
        "%Y-%m-%d %H:%M:%S%.f%:z",
        "%Y-%m-%d %H:%M:%S%.f%z",
        "%Y-%m-%d %H:%M:%S%.f%#z",
    ] {
        if let Ok(dt) = DateTime::parse_from_str(s, fmt) {
            return Some(dt.with_timezone(&Utc));
        }
    }
    NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f")
        .ok()
        .map(|naive| naive.and_utc())
}

fn parse_key_text(data_type: &str, s: &str) -> Result<KeyValue, SourceError> {
    if is_int_type(data_type) || data_type == "numeric" {
        return s
            .parse::<i64>()
            .map(KeyValue::Int)
            .map_err(|e| SourceError::Codec(format!("cannot parse integer key {s:?}: {e}")));
    }
    if data_type == "timestamp with time zone" {
        if let Some(dt) = parse_timestamp_with_tz(s) {
            return Ok(KeyValue::Timestamp(dt));
        }
    }
    if data_type == "timestamp without time zone" {
        if let Ok(naive) = NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f") {
            return Ok(KeyValue::Timestamp(naive.and_utc()));
        }
    }
    if data_type == "date" {
        if let Ok(d) = NaiveDate::parse_from_str(s, "%Y-%m-%d") {
            return Ok(KeyValue::String(d.to_string()));
        }
    }
    Ok(KeyValue::String(s.to_string()))
}

fn decode_pg_value(row: &PgRow, idx: usize, data_type: &str) -> Result<Value, SourceError> {
    macro_rules! dec {
        ($t:ty, $f:expr) => {{
            match row.try_get::<Option<$t>, _>(idx)? {
                Some(v) => $f(v),
                None => Value::Null,
            }
        }};
    }
    let value = match data_type {
        "smallint" => dec!(i16, |v| Value::Int(v as i64)),
        "integer" => dec!(i32, |v| Value::Int(v as i64)),
        "bigint" => dec!(i64, Value::Int),
        "real" => dec!(f32, |v| Value::Float(v as f64)),
        "double precision" => dec!(f64, Value::Float),
        "numeric" | "decimal" => dec!(Decimal, Value::Decimal),
        "boolean" => dec!(bool, Value::Bool),
        "text" | "character varying" | "character" | "char" | "bpchar" | "citext" | "name" => {
            dec!(String, Value::String)
        }
        "timestamp with time zone" => dec!(DateTime<Utc>, Value::Timestamp),
        "timestamp without time zone" => dec!(NaiveDateTime, Value::NaiveTimestamp),
        "date" => dec!(NaiveDate, Value::Date),
        "time without time zone" => dec!(NaiveTime, Value::Time),
        "bytea" => dec!(Vec<u8>, Value::Bytes),
        "json" | "jsonb" => {
            // Selected with ::text cast.
            match row.try_get::<Option<String>, _>(idx)? {
                Some(s) => {
                    let parsed: serde_json::Value = serde_json::from_str(&s)
                        .map_err(|e| SourceError::Codec(format!("invalid json value: {e}")))?;
                    Value::Json(parsed)
                }
                None => Value::Null,
            }
        }
        _ => {
            // Selected with ::text cast.
            dec!(String, Value::String)
        }
    };
    Ok(value)
}

/// Returns the SELECT expression for a projection column and whether decoding
/// uses the cast-to-text fallback path.
fn select_expr(data_type: &str, col: &str) -> String {
    let q = qi(col);
    match data_type {
        "smallint"
        | "integer"
        | "bigint"
        | "real"
        | "double precision"
        | "numeric"
        | "decimal"
        | "boolean"
        | "text"
        | "character varying"
        | "character"
        | "char"
        | "bpchar"
        | "citext"
        | "name"
        | "timestamp with time zone"
        | "timestamp without time zone"
        | "date"
        | "time without time zone"
        | "bytea" => q,
        _ => format!("{q}::text"),
    }
}

fn decode_kind(data_type: &str) -> &str {
    match data_type {
        "json" | "jsonb" => "json",
        "smallint"
        | "integer"
        | "bigint"
        | "real"
        | "double precision"
        | "numeric"
        | "decimal"
        | "boolean"
        | "text"
        | "character varying"
        | "character"
        | "char"
        | "bpchar"
        | "citext"
        | "name"
        | "timestamp with time zone"
        | "timestamp without time zone"
        | "date"
        | "time without time zone"
        | "bytea" => data_type,
        _ => "fallback_text",
    }
}

fn decode_row(row: &PgRow, decode_kinds: &[String]) -> Result<Vec<Value>, SourceError> {
    let mut values = Vec::with_capacity(decode_kinds.len());
    for (i, kind) in decode_kinds.iter().enumerate() {
        let value = match kind.as_str() {
            "json" => row
                .try_get::<Option<String>, _>(i)
                .map_err(SourceError::Database)
                .and_then(|s| match s {
                    Some(s) => serde_json::from_str::<serde_json::Value>(&s)
                        .map(Value::Json)
                        .map_err(|e| SourceError::Codec(format!("invalid json: {e}"))),
                    None => Ok(Value::Null),
                }),
            "fallback_text" => row
                .try_get::<Option<String>, _>(i)
                .map(|v| v.map(Value::String).unwrap_or(Value::Null))
                .map_err(SourceError::Database),
            dt => decode_pg_value(row, i, dt),
        };
        values.push(value?);
    }
    Ok(values)
}

fn hash_columns(
    meta: &TableMeta,
    key: &[ColumnRef],
    cols: &[ColumnRef],
) -> Result<Vec<String>, SourceError> {
    let mut all_cols: Vec<String> = key.to_vec();
    for c in cols {
        if !all_cols.contains(c) {
            all_cols.push(c.clone());
        }
    }
    if all_cols.is_empty() {
        return Err(SourceError::Config("no columns to hash".into()));
    }
    for c in &all_cols {
        if !meta.has_column(c) {
            return Err(SourceError::Config(format!("column {c:?} not found")));
        }
    }
    Ok(all_cols)
}

fn hash_row_expr(all_cols: &[String]) -> String {
    format!(
        "concat_ws('|', {})",
        all_cols
            .iter()
            .map(|c| format!("COALESCE({}::text, '\\N')", qi(c)))
            .collect::<Vec<_>>()
            .join(", ")
    )
}

#[async_trait]
impl Source for PgSource {
    async fn metadata(&self, table: &TableRef) -> Result<TableMeta, SourceError> {
        let cache_key = (table.schema.clone(), table.table.clone());
        if let Some(meta) = self.meta_cache.read().await.get(&cache_key).cloned() {
            return Ok(meta);
        }
        let schema = Self::resolve_schema(table);
        let rows = sqlx::query(
            "SELECT column_name, data_type, is_nullable \
             FROM information_schema.columns \
             WHERE table_schema = COALESCE($1::text, current_schema()) AND table_name = $2 \
             ORDER BY ordinal_position",
        )
        .bind(schema)
        .bind(&table.table)
        .fetch_all(&self.pool)
        .await?;

        if rows.is_empty() {
            return Err(SourceError::Config(format!(
                "table {:?} not found (schema {:?})",
                table.table, table.schema
            )));
        }
        let mut columns = Vec::with_capacity(rows.len());
        for row in rows {
            let name: String = row.try_get("column_name")?;
            let data_type: String = row.try_get("data_type")?;
            let nullable: String = row.try_get("is_nullable")?;
            columns.push(ColumnMeta {
                name,
                data_type,
                nullable: nullable.eq_ignore_ascii_case("YES"),
            });
        }

        let pk_rows = sqlx::query(
            "SELECT kcu.column_name \
             FROM information_schema.table_constraints tc \
             JOIN information_schema.key_column_usage kcu \
               ON tc.constraint_name = kcu.constraint_name \
              AND tc.table_schema = kcu.table_schema \
              AND tc.table_name = kcu.table_name \
             WHERE tc.constraint_type = 'PRIMARY KEY' \
               AND tc.table_schema = COALESCE($1::text, current_schema()) \
               AND tc.table_name = $2 \
             ORDER BY kcu.ordinal_position",
        )
        .bind(schema)
        .bind(&table.table)
        .fetch_all(&self.pool)
        .await?;
        let primary_key = pk_rows
            .iter()
            .map(|r| r.try_get::<String, _>("column_name"))
            .collect::<Result<Vec<_>, _>>()?;

        let meta = TableMeta {
            columns,
            primary_key,
        };
        self.meta_cache
            .write()
            .await
            .insert(cache_key, meta.clone());
        Ok(meta)
    }

    async fn count(
        &self,
        table: &TableRef,
        range: Option<&KeyRange>,
        key: &[ColumnRef],
    ) -> Result<u64, SourceError> {
        let meta = self.metadata(table).await?;
        let (where_sql, binds) = match range {
            Some(r) => range_predicate(&meta, key, r, 1)?,
            None => (String::new(), Vec::new()),
        };
        let sql = format!(
            "SELECT COUNT(*)::bigint FROM {}{where_sql}",
            Self::table_sql(table)
        );
        let mut query = sqlx::query_scalar::<_, i64>(&sql);
        for b in binds {
            query = match b {
                KeyValue::Int(v) => query.bind(v),
                KeyValue::String(v) => query.bind(v),
                KeyValue::Timestamp(v) => query.bind(v),
                KeyValue::Bytes(v) => query.bind(v),
            };
        }
        let count = self
            .with_aggregate_timeout("count", async {
                let value = query.fetch_one(&self.pool).await?;
                Ok::<i64, SourceError>(value)
            })
            .await?;
        Ok(count as u64)
    }

    async fn minmax(
        &self,
        table: &TableRef,
        key: &[ColumnRef],
    ) -> Result<(KeyValue, KeyValue), SourceError> {
        let meta = self.metadata(table).await?;
        let key_col = key
            .first()
            .ok_or_else(|| SourceError::Config("key must not be empty".into()))?;
        let data_type = meta
            .column_type(key_col)
            .ok_or_else(|| SourceError::Config(format!("key column {key_col:?} not found")))?
            .to_string();
        let expr = collate_expr(&meta, key_col);
        let sql = format!(
            "SELECT MIN({expr})::text AS min_v, MAX({expr})::text AS max_v FROM {}",
            Self::table_sql(table)
        );
        let row = self
            .with_aggregate_timeout("minmax", async {
                let row = sqlx::query(&sql).fetch_one(&self.pool).await?;
                Ok::<PgRow, SourceError>(row)
            })
            .await?;
        let min_v: Option<String> = row.try_get("min_v")?;
        let max_v: Option<String> = row.try_get("max_v")?;
        match (min_v, max_v) {
            (Some(min_v), Some(max_v)) => Ok((
                parse_key_text(&data_type, &min_v)?,
                parse_key_text(&data_type, &max_v)?,
            )),
            _ => Err(SourceError::Config(format!(
                "table {:?} is empty",
                table.table
            ))),
        }
    }

    async fn quantiles(
        &self,
        table: &TableRef,
        key: &[ColumnRef],
        buckets: usize,
    ) -> Result<Vec<KeyValue>, SourceError> {
        let meta = self.metadata(table).await?;
        let key_col = key
            .first()
            .ok_or_else(|| SourceError::Config("key must not be empty".into()))?;
        if buckets < 2 {
            return Ok(Vec::new());
        }
        let data_type = meta
            .column_type(key_col)
            .ok_or_else(|| SourceError::Config(format!("key column {key_col:?} not found")))?
            .to_string();
        let expr = collate_expr(&meta, key_col);
        let sql = format!(
            "WITH ranked AS ( \
                SELECT {expr} AS k, NTILE($1) OVER (ORDER BY {expr}) AS bucket \
                FROM {} WHERE {} IS NOT NULL \
             ) \
             SELECT bucket::int AS bucket, MIN(k)::text AS min_k \
             FROM ranked GROUP BY bucket ORDER BY bucket",
            Self::table_sql(table),
            qi(key_col)
        );
        let rows = self
            .with_aggregate_timeout("quantiles", async {
                let rows = sqlx::query(&sql)
                    .bind(buckets as i32)
                    .fetch_all(&self.pool)
                    .await?;
                Ok::<Vec<PgRow>, SourceError>(rows)
            })
            .await?;
        let mut boundaries = Vec::new();
        for row in rows {
            let bucket: i32 = row.try_get("bucket")?;
            let min_k: Option<String> = row.try_get("min_k")?;
            if bucket >= 2 {
                if let Some(s) = min_k {
                    boundaries.push(parse_key_text(&data_type, &s)?);
                }
            }
        }
        boundaries.sort();
        boundaries.dedup();
        Ok(boundaries)
    }

    async fn count_and_hash(
        &self,
        table: &TableRef,
        range: Option<&KeyRange>,
        key: &[ColumnRef],
        cols: &[ColumnRef],
    ) -> Result<(u64, u128), SourceError> {
        let meta = self.metadata(table).await?;
        let all_cols = hash_columns(&meta, key, cols)?;
        let row_expr = hash_row_expr(&all_cols);
        let (where_sql, binds) = match range {
            Some(r) => range_predicate(&meta, key, r, 1)?,
            None => (String::new(), Vec::new()),
        };
        let sql = format!(
            "SELECT COUNT(*)::bigint AS cnt, \
                    COALESCE(BIT_XOR(hashtextextended({row_expr}, 0)), 0)::bigint AS lo, \
                    COALESCE(BIT_XOR(hashtextextended({row_expr}, 1)), 0)::bigint AS hi \
             FROM {}{where_sql}",
            Self::table_sql(table)
        );
        let mut query = sqlx::query(&sql);
        for b in binds {
            query = bind_owned(query, b);
        }
        let row = self
            .with_aggregate_timeout("count_and_hash", async {
                let row = query.fetch_one(&self.pool).await?;
                Ok::<PgRow, SourceError>(row)
            })
            .await?;
        let cnt: i64 = row.try_get("cnt")?;
        let lo: i64 = row.try_get("lo")?;
        let hi: i64 = row.try_get("hi")?;
        Ok((
            (cnt as u64),
            ((hi as u64 as u128) << 64) | (lo as u64 as u128),
        ))
    }

    async fn hash(
        &self,
        table: &TableRef,
        range: Option<&KeyRange>,
        key: &[ColumnRef],
        cols: &[ColumnRef],
    ) -> Result<u128, SourceError> {
        let meta = self.metadata(table).await?;
        let all_cols = hash_columns(&meta, key, cols)?;
        let row_expr = hash_row_expr(&all_cols);
        let (where_sql, binds) = match range {
            Some(r) => range_predicate(&meta, key, r, 1)?,
            None => (String::new(), Vec::new()),
        };
        let sql = format!(
            "SELECT COALESCE(BIT_XOR(hashtextextended({row_expr}, 0)), 0)::bigint AS lo, \
                    COALESCE(BIT_XOR(hashtextextended({row_expr}, 1)), 0)::bigint AS hi \
             FROM {}{where_sql}",
            Self::table_sql(table)
        );
        let mut query = sqlx::query(&sql);
        for b in binds {
            query = bind_owned(query, b);
        }
        let row = self
            .with_aggregate_timeout("hash", async {
                let row = query.fetch_one(&self.pool).await?;
                Ok::<PgRow, SourceError>(row)
            })
            .await?;
        let lo: i64 = row.try_get("lo")?;
        let hi: i64 = row.try_get("hi")?;
        Ok(((hi as u64 as u128) << 64) | (lo as u64 as u128))
    }

    async fn stream_range(
        &self,
        table: &TableRef,
        range: Option<&KeyRange>,
        key: &[ColumnRef],
        cols: &[ColumnRef],
        batch_size: usize,
    ) -> Result<BoxStream<'static, Result<RecordBatch, SourceError>>, SourceError> {
        if batch_size == 0 {
            return Err(SourceError::Config("batch_size must be > 0".into()));
        }
        let meta = self.metadata(table).await?;
        if key.is_empty() {
            return Err(SourceError::Config("key must not be empty".into()));
        }
        let mut proj: Vec<String> = key.to_vec();
        for c in cols {
            if !proj.contains(c) {
                proj.push(c.clone());
            }
        }
        for c in &proj {
            if !meta.has_column(c) {
                return Err(SourceError::Config(format!(
                    "column {c:?} not found in table {:?}",
                    table.table
                )));
            }
        }
        let data_types: Vec<String> = proj
            .iter()
            .map(|c| meta.column_type(c).unwrap_or("text").to_string())
            .collect();
        let select_list = proj
            .iter()
            .zip(data_types.iter())
            .map(|(c, dt)| select_expr(dt, c))
            .collect::<Vec<_>>()
            .join(", ");
        let order_list = key
            .iter()
            .map(|c| collate_expr(&meta, c))
            .collect::<Vec<_>>()
            .join(", ");
        let (where_sql, binds) = match range {
            Some(r) => range_predicate(&meta, key, r, 1)?,
            None => (String::new(), Vec::new()),
        };
        let table_sql = Self::table_sql(table);
        let sql = format!("SELECT {select_list} FROM {table_sql}{where_sql} ORDER BY {order_list}");
        let decode_kinds: Vec<String> = data_types
            .iter()
            .map(|dt| decode_kind(dt).to_string())
            .collect();
        let (tx, rx) = tokio::sync::mpsc::channel::<Result<RecordBatch, SourceError>>(4);

        if self.options.cursor_fallback {
            warn!(
                cursor_fallback = true,
                table = %table.table,
                "cursor streaming unavailable; falling back to LIMIT/OFFSET pagination"
            );
            let pool = self.pool.clone();
            tokio::spawn(async move {
                let mut offset: i64 = 0;
                loop {
                    let limit_idx = binds.len() + 1;
                    let offset_idx = limit_idx + 1;
                    let sql = format!(
                        "SELECT {select_list} FROM {table_sql}{where_sql} ORDER BY {order_list} \
                         LIMIT ${limit_idx} OFFSET ${offset_idx}"
                    );
                    let mut query = sqlx::query(&sql);
                    for b in &binds {
                        query = bind_owned(query, b.clone());
                    }
                    query = query.bind(batch_size as i64).bind(offset);
                    let rows = match query.fetch_all(&pool).await {
                        Ok(rows) => rows,
                        Err(e) => {
                            let _ = tx.send(Err(SourceError::Database(e))).await;
                            return;
                        }
                    };
                    let n = rows.len();
                    if n == 0 {
                        return;
                    }
                    let mut buf = Vec::with_capacity(n);
                    for row in &rows {
                        match decode_row(row, &decode_kinds) {
                            Ok(values) => buf.push(values),
                            Err(e) => {
                                let _ = tx.send(Err(e)).await;
                                return;
                            }
                        }
                    }
                    match batch_from_rows(&proj, &buf) {
                        Ok(b) => {
                            if tx.send(Ok(b)).await.is_err() {
                                return;
                            }
                        }
                        Err(e) => {
                            let _ = tx.send(Err(e)).await;
                            return;
                        }
                    }
                    offset += n as i64;
                    if n < batch_size {
                        return;
                    }
                }
            });
            return Ok(Box::pin(ReceiverStream::new(rx)));
        }

        let pool = self.pool.clone();
        tokio::spawn(async move {
            // Per-stream REPEATABLE READ READ ONLY snapshot so concurrent
            // writers cannot make a single partition inconsistent.
            let mut conn = match pool.acquire().await {
                Ok(conn) => conn,
                Err(e) => {
                    let _ = tx.send(Err(SourceError::Database(e))).await;
                    return;
                }
            };
            if let Err(e) = sqlx::query("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
                .execute(&mut *conn)
                .await
            {
                let _ = tx.send(Err(SourceError::Database(e))).await;
                return;
            }
            let mut query = sqlx::query(&sql);
            for b in binds {
                query = bind_owned(query, b);
            }
            let mut buf: Vec<Vec<Value>> = Vec::with_capacity(batch_size);
            {
                let mut stream = query.fetch(&mut *conn);
                loop {
                    match stream.next().await {
                        Some(Ok(row)) => match decode_row(&row, &decode_kinds) {
                            Ok(values) => buf.push(values),
                            Err(e) => {
                                let _ = tx.send(Err(e)).await;
                                return;
                            }
                        },
                        Some(Err(e)) => {
                            let _ = tx.send(Err(SourceError::Database(e))).await;
                            return;
                        }
                        None => break,
                    }
                    if buf.len() >= batch_size {
                        let batch = batch_from_rows(&proj, &buf);
                        buf.clear();
                        match batch {
                            Ok(b) => {
                                if tx.send(Ok(b)).await.is_err() {
                                    return;
                                }
                            }
                            Err(e) => {
                                let _ = tx.send(Err(e)).await;
                                return;
                            }
                        }
                    }
                }
            }
            if !buf.is_empty() {
                match batch_from_rows(&proj, &buf) {
                    Ok(b) => {
                        let _ = tx.send(Ok(b)).await;
                    }
                    Err(e) => {
                        let _ = tx.send(Err(e)).await;
                    }
                }
            }
            let _ = sqlx::query("COMMIT").execute(&mut *conn).await;
        });
        Ok(Box::pin(ReceiverStream::new(rx)))
    }

    fn sql_dialect(&self) -> Dialect {
        Dialect::Postgres
    }

    fn cursor_supported(&self) -> bool {
        !self.options.cursor_fallback
    }

    async fn has_index(&self, table: &TableRef, key: &[ColumnRef]) -> Result<bool, SourceError> {
        let key_col = key
            .first()
            .ok_or_else(|| SourceError::Config("key must not be empty".into()))?;
        let schema = Self::resolve_schema(table);
        let exists = self
            .with_aggregate_timeout("has_index", async {
                let exists: bool = sqlx::query_scalar(
                    "SELECT EXISTS ( \
                        SELECT 1 FROM pg_index i \
                        JOIN pg_class c ON c.oid = i.indrelid \
                        JOIN pg_namespace n ON n.oid = c.relnamespace \
                        JOIN pg_attribute a ON a.attrelid = c.oid \
                            AND a.attname = $3 AND NOT a.attisdropped \
                        WHERE n.nspname = COALESCE($1::text, current_schema()) \
                          AND c.relname = $2 AND i.indkey[0] = a.attnum )",
                )
                .bind(schema)
                .bind(&table.table)
                .bind(key_col)
                .fetch_one(&self.pool)
                .await?;
                Ok::<bool, SourceError>(exists)
            })
            .await?;
        Ok(exists)
    }

    async fn null_key_count(
        &self,
        table: &TableRef,
        key: &[ColumnRef],
    ) -> Result<u64, SourceError> {
        if key.is_empty() {
            return Ok(0);
        }
        let meta = self.metadata(table).await?;
        for c in key {
            if !meta.has_column(c) {
                return Err(SourceError::Config(format!("key column {c:?} not found")));
            }
        }
        let cond = key
            .iter()
            .map(|c| format!("{} IS NULL", qi(c)))
            .collect::<Vec<_>>()
            .join(" OR ");
        let sql = format!(
            "SELECT COUNT(*)::bigint FROM {} WHERE {cond}",
            Self::table_sql(table)
        );
        let count = self
            .with_aggregate_timeout("null_key_count", async {
                let value: i64 = sqlx::query_scalar(&sql).fetch_one(&self.pool).await?;
                Ok::<i64, SourceError>(value)
            })
            .await?;
        Ok(count as u64)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_postgres_timestamptz_text_forms() {
        let expected = DateTime::parse_from_rfc3339("2024-01-01T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        for text in [
            "2024-01-01T00:00:00Z",
            "2024-01-01 00:00:00+00",
            "2024-01-01 00:00:00.000000+00",
            "2024-01-01 00:00:00+00:00",
            "2024-01-01 00:00:00+0000",
            "2024-01-01 03:00:00+03",
            "2024-01-01 00:00:00",
        ] {
            let parsed =
                parse_timestamp_with_tz(text).unwrap_or_else(|| panic!("failed to parse {text:?}"));
            assert_eq!(parsed, expected, "parsed {text:?}");
        }
        let kv = parse_key_text("timestamp with time zone", "2024-01-01 00:00:00+00").unwrap();
        assert!(matches!(kv, KeyValue::Timestamp(_)));
    }

    #[test]
    fn parses_date_key_text_like_value_conversion() {
        let date = NaiveDate::from_ymd_opt(2024, 5, 1).unwrap();
        let from_text = parse_key_text("date", "2024-05-01").unwrap();
        let from_value = KeyValue::from_value(&Value::Date(date)).unwrap();
        assert_eq!(from_text, KeyValue::String("2024-05-01".to_string()));
        assert_eq!(from_text, from_value);
    }
}
