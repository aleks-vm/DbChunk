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
use sqlx::mysql::{MySqlArguments, MySqlConnectOptions, MySqlPoolOptions, MySqlRow};
use sqlx::{MySql, MySqlPool, Row};
use tokio::sync::RwLock;
use tokio_stream::wrappers::ReceiverStream;
use tracing::warn;

use crate::arrow_util::batch_from_rows;
use crate::diff::{KeyValue, Value};
use crate::source::{
    portable_hash, ColumnMeta, ColumnRef, Dialect, KeyRange, Source, SourceError, TableMeta,
    TableRef,
};

/// Connection options for [`MysqlSource`].
#[derive(Debug, Clone)]
pub struct MysqlOptions {
    /// Session `max_statement_time` in milliseconds (MariaDB). `0` disables it.
    pub statement_timeout_ms: u64,
    /// Client-side timeout for aggregate queries (`count`, `minmax`, `hash`,
    /// `quantiles`). Does not affect streaming cursors.
    pub aggregate_timeout_ms: u64,
    /// Force the LIMIT/OFFSET pagination fallback instead of a cursor stream.
    pub cursor_fallback: bool,
}

impl Default for MysqlOptions {
    fn default() -> Self {
        Self {
            statement_timeout_ms: 0,
            aggregate_timeout_ms: 30_000,
            cursor_fallback: false,
        }
    }
}

type MetaCache = Arc<RwLock<HashMap<(Option<String>, String), TableMeta>>>;

/// MySQL / MariaDB implementation of [`Source`].
#[derive(Clone)]
pub struct MysqlSource {
    pool: MySqlPool,
    options: MysqlOptions,
    meta_cache: MetaCache,
}

impl MysqlSource {
    pub async fn new(dsn: &str) -> Result<Self, SourceError> {
        Self::new_with_options(dsn, MysqlOptions::default()).await
    }

    pub async fn new_with_options(dsn: &str, options: MysqlOptions) -> Result<Self, SourceError> {
        let connect_options = MySqlConnectOptions::from_str(dsn)
            .map_err(SourceError::Database)?
            .timezone(Some("+00:00".to_string()));
        let statement_timeout_ms = options.statement_timeout_ms;
        let pool = MySqlPoolOptions::new()
            .max_connections(16)
            .after_connect(move |conn, _meta| {
                Box::pin(async move {
                    if statement_timeout_ms > 0 {
                        let secs = statement_timeout_ms as f64 / 1000.0;
                        // MariaDB supports max_statement_time; other servers
                        // reject it and keep the client-side aggregate timeout.
                        let _ = sqlx::query(&format!("SET SESSION max_statement_time = {secs}"))
                            .execute(&mut *conn)
                            .await;
                    }
                    Ok(())
                })
            })
            .connect_with(connect_options)
            .await?;
        Ok(Self {
            pool,
            options,
            meta_cache: Arc::new(RwLock::new(HashMap::new())),
        })
    }

    pub fn from_pool(pool: MySqlPool) -> Self {
        Self {
            pool,
            options: MysqlOptions::default(),
            meta_cache: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub fn pool(&self) -> &MySqlPool {
        &self.pool
    }

    pub fn options(&self) -> &MysqlOptions {
        &self.options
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
    format!("`{}`", ident.replace('`', "``"))
}

fn is_text_type(data_type: &str) -> bool {
    matches!(
        data_type,
        "char" | "varchar" | "tinytext" | "text" | "mediumtext" | "longtext" | "enum" | "set"
    )
}

fn is_int_type(data_type: &str) -> bool {
    matches!(
        data_type,
        "boolean" | "tinyint" | "smallint" | "mediumint" | "int" | "integer" | "bigint" | "year"
    )
}

fn is_float_type(data_type: &str) -> bool {
    matches!(data_type, "float" | "double" | "double precision" | "real")
}

fn is_blob_type(data_type: &str) -> bool {
    matches!(
        data_type,
        "binary" | "varbinary" | "tinyblob" | "blob" | "mediumblob" | "longblob"
    )
}

fn order_expr(meta: &TableMeta, col: &str) -> String {
    let q = qi(col);
    match meta.column_type(col) {
        Some(dt) if is_text_type(dt) => format!("CAST({q} AS BINARY)"),
        _ => q,
    }
}

fn range_predicate(
    meta: &TableMeta,
    key: &[ColumnRef],
    range: &KeyRange,
) -> Result<(String, Vec<KeyValue>), SourceError> {
    let key_col = key
        .first()
        .ok_or_else(|| SourceError::Config("key must not be empty".into()))?;
    if !meta.has_column(key_col) {
        return Err(SourceError::Config(format!(
            "key column {key_col:?} not found in table"
        )));
    }
    let expr = order_expr(meta, key_col);
    let mut parts = Vec::new();
    let mut binds = Vec::new();
    if let Some(from) = &range.from {
        let op = if range.inclusive_from { ">=" } else { ">" };
        parts.push(format!("{expr} {op} ?"));
        binds.push(from.clone());
    }
    if let Some(to) = &range.to {
        let op = if range.inclusive_to { "<=" } else { "<" };
        parts.push(format!("{expr} {op} ?"));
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
    query: sqlx::query::Query<'q, MySql, MySqlArguments>,
    key: KeyValue,
) -> sqlx::query::Query<'q, MySql, MySqlArguments> {
    match key {
        KeyValue::Int(v) => query.bind(v),
        KeyValue::String(v) => query.bind(v),
        KeyValue::Timestamp(v) => query.bind(v),
        KeyValue::Bytes(v) => query.bind(v),
    }
}

fn parse_key_text(data_type: &str, s: &str) -> Result<KeyValue, SourceError> {
    if is_int_type(data_type) {
        return s
            .parse::<i64>()
            .map(KeyValue::Int)
            .map_err(|e| SourceError::Codec(format!("cannot parse integer key {s:?}: {e}")));
    }
    if matches!(data_type, "decimal" | "numeric") {
        if let Ok(v) = s.parse::<i64>() {
            return Ok(KeyValue::Int(v));
        }
        return Ok(KeyValue::String(s.to_string()));
    }
    if data_type == "timestamp" || data_type == "datetime" {
        if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
            return Ok(KeyValue::Timestamp(dt.with_timezone(&Utc)));
        }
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

/// SELECT expression for a projection column.
fn select_expr(data_type: &str, col: &str) -> String {
    let q = qi(col);
    match data_type {
        dt if is_int_type(dt) => format!("CAST({q} AS SIGNED)"),
        dt if is_text_type(dt) || dt == "json" => format!("CAST({q} AS CHAR)"),
        dt if is_float_type(dt) || is_blob_type(dt) => q,
        "decimal" | "numeric" | "timestamp" | "datetime" | "date" | "time" => q,
        _ => format!("CAST({q} AS CHAR)"),
    }
}

fn decode_kind(data_type: &str) -> &str {
    match data_type {
        "boolean" => "boolean",
        "tinyint" | "smallint" | "mediumint" | "int" | "integer" | "bigint" | "year" => "int",
        "float" | "real" => "float32",
        "double" | "double precision" => "float64",
        "decimal" | "numeric" => "decimal",
        "timestamp" => "timestamp",
        "datetime" => "datetime",
        "date" => "date",
        "time" => "time",
        "json" => "json",
        dt if is_blob_type(dt) => "bytes",
        dt if is_text_type(dt) => "string",
        _ => "fallback_text",
    }
}

fn decode_row(row: &MySqlRow, decode_kinds: &[String]) -> Result<Vec<Value>, SourceError> {
    let mut values = Vec::with_capacity(decode_kinds.len());
    for (i, kind) in decode_kinds.iter().enumerate() {
        let value = match kind.as_str() {
            "boolean" => match row.try_get::<Option<i64>, _>(i)? {
                Some(v) => Value::Bool(v != 0),
                None => Value::Null,
            },
            "int" => match row.try_get::<Option<i64>, _>(i)? {
                Some(v) => Value::Int(v),
                None => Value::Null,
            },
            "float32" => match row.try_get::<Option<f32>, _>(i)? {
                Some(v) => Value::Float(v as f64),
                None => Value::Null,
            },
            "float64" => match row.try_get::<Option<f64>, _>(i)? {
                Some(v) => Value::Float(v),
                None => Value::Null,
            },
            "decimal" => match row.try_get::<Option<Decimal>, _>(i)? {
                Some(v) => Value::Decimal(v),
                None => Value::Null,
            },
            "timestamp" => match row.try_get::<Option<DateTime<Utc>>, _>(i)? {
                Some(v) => Value::Timestamp(v),
                None => Value::Null,
            },
            "datetime" => match row.try_get::<Option<NaiveDateTime>, _>(i)? {
                Some(v) => Value::NaiveTimestamp(v),
                None => Value::Null,
            },
            "date" => match row.try_get::<Option<NaiveDate>, _>(i)? {
                Some(v) => Value::Date(v),
                None => Value::Null,
            },
            "time" => match row.try_get::<Option<NaiveTime>, _>(i)? {
                Some(v) => Value::Time(v),
                None => Value::Null,
            },
            "bytes" => match row.try_get::<Option<Vec<u8>>, _>(i)? {
                Some(v) => Value::Bytes(v),
                None => Value::Null,
            },
            "json" => match row.try_get::<Option<String>, _>(i)? {
                Some(s) => {
                    let parsed: serde_json::Value = serde_json::from_str(&s)
                        .map_err(|e| SourceError::Codec(format!("invalid json value: {e}")))?;
                    Value::Json(parsed)
                }
                None => Value::Null,
            },
            "string" | "fallback_text" => match row.try_get::<Option<String>, _>(i)? {
                Some(v) => Value::String(v),
                None => Value::Null,
            },
            other => return Err(SourceError::Codec(format!("unknown decode kind {other:?}"))),
        };
        values.push(value);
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

#[async_trait]
impl Source for MysqlSource {
    async fn metadata(&self, table: &TableRef) -> Result<TableMeta, SourceError> {
        let cache_key = (table.schema.clone(), table.table.clone());
        if let Some(meta) = self.meta_cache.read().await.get(&cache_key).cloned() {
            return Ok(meta);
        }
        let schema = Self::resolve_schema(table);
        let rows = sqlx::query(
            "SELECT COLUMN_NAME, DATA_TYPE, COLUMN_TYPE, IS_NULLABLE \
             FROM information_schema.COLUMNS \
             WHERE TABLE_SCHEMA = COALESCE(?, DATABASE()) AND TABLE_NAME = ? \
             ORDER BY ORDINAL_POSITION",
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
            let name: String = row.try_get(0)?;
            let mut data_type: String = row.try_get(1)?;
            let column_type: String = row.try_get(2)?;
            let nullable: String = row.try_get(3)?;
            data_type = data_type.to_ascii_lowercase();
            if data_type == "tinyint" && column_type.to_ascii_lowercase().starts_with("tinyint(1)")
            {
                data_type = "boolean".to_string();
            }
            columns.push(ColumnMeta {
                name,
                data_type,
                nullable: nullable.eq_ignore_ascii_case("YES"),
            });
        }

        let pk_rows = sqlx::query(
            "SELECT kcu.COLUMN_NAME \
             FROM information_schema.TABLE_CONSTRAINTS tc \
             JOIN information_schema.KEY_COLUMN_USAGE kcu \
               ON tc.CONSTRAINT_NAME = kcu.CONSTRAINT_NAME \
              AND tc.TABLE_SCHEMA = kcu.TABLE_SCHEMA \
              AND tc.TABLE_NAME = kcu.TABLE_NAME \
             WHERE tc.CONSTRAINT_TYPE = 'PRIMARY KEY' \
               AND tc.TABLE_SCHEMA = COALESCE(?, DATABASE()) \
               AND tc.TABLE_NAME = ? \
             ORDER BY kcu.ORDINAL_POSITION",
        )
        .bind(schema)
        .bind(&table.table)
        .fetch_all(&self.pool)
        .await?;
        let primary_key = pk_rows
            .iter()
            .map(|r| r.try_get::<String, _>(0))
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
            Some(r) => range_predicate(&meta, key, r)?,
            None => (String::new(), Vec::new()),
        };
        let sql = format!(
            "SELECT CAST(COUNT(*) AS SIGNED) FROM {}{where_sql}",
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
        let expr = order_expr(&meta, key_col);
        let sql = format!(
            "SELECT CAST(MIN({expr}) AS CHAR) AS min_v, CAST(MAX({expr}) AS CHAR) AS max_v FROM {}",
            Self::table_sql(table)
        );
        let row = self
            .with_aggregate_timeout("minmax", async {
                let row = sqlx::query(&sql).fetch_one(&self.pool).await?;
                Ok::<MySqlRow, SourceError>(row)
            })
            .await?;
        let min_v: Option<String> = row.try_get(0)?;
        let max_v: Option<String> = row.try_get(1)?;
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
        let expr = order_expr(&meta, key_col);
        let n_buckets = buckets as i64;
        let sql = format!(
            "WITH ranked AS ( \
                SELECT {expr} AS k, NTILE(?) OVER (ORDER BY {expr}) AS bucket \
                FROM {} WHERE {} IS NOT NULL \
             ) \
             SELECT bucket, CAST(MIN(k) AS CHAR) AS min_k \
             FROM ranked GROUP BY bucket ORDER BY bucket",
            Self::table_sql(table),
            qi(key_col)
        );
        let rows = self
            .with_aggregate_timeout("quantiles", async {
                let rows = sqlx::query(&sql)
                    .bind(n_buckets)
                    .fetch_all(&self.pool)
                    .await?;
                Ok::<Vec<MySqlRow>, SourceError>(rows)
            })
            .await?;
        let mut boundaries = Vec::new();
        for row in rows {
            let bucket: i64 = row.try_get(0)?;
            let min_k: Option<String> = row.try_get(1)?;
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

    async fn hash(
        &self,
        table: &TableRef,
        range: Option<&KeyRange>,
        key: &[ColumnRef],
        cols: &[ColumnRef],
    ) -> Result<u128, SourceError> {
        let meta = self.metadata(table).await?;
        hash_columns(&meta, key, cols)?;
        // Canonical streaming hash shared with the other SQL backends so that
        // fast-mode and precheck hashes are comparable across dialects.
        portable_hash(self, table, range, key, cols).await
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
            .map(|c| order_expr(&meta, c))
            .collect::<Vec<_>>()
            .join(", ");
        let (where_sql, binds) = match range {
            Some(r) => range_predicate(&meta, key, r)?,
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
                    let sql = format!(
                        "SELECT {select_list} FROM {table_sql}{where_sql} ORDER BY {order_list} \
                         LIMIT ? OFFSET ?"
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
            // A consistent snapshot per stream keeps each partition read
            // coherent even while other sessions commit writes.
            let mut conn = match pool.acquire().await {
                Ok(conn) => conn,
                Err(e) => {
                    let _ = tx.send(Err(SourceError::Database(e))).await;
                    return;
                }
            };
            if let Err(e) = sqlx::query("START TRANSACTION WITH CONSISTENT SNAPSHOT")
                .execute(&mut *conn)
                .await
            {
                let _ = tx.send(Err(SourceError::Database(e))).await;
                return;
            }
            let outcome: Result<(), SourceError> = async {
                let mut query = sqlx::query(&sql);
                for b in binds {
                    query = bind_owned(query, b);
                }
                let mut buf: Vec<Vec<Value>> = Vec::with_capacity(batch_size);
                {
                    let mut stream = query.fetch(&mut *conn);
                    while let Some(item) = stream.next().await {
                        let row = item?;
                        let values = decode_row(&row, &decode_kinds)?;
                        buf.push(values);
                        if buf.len() >= batch_size {
                            let batch = batch_from_rows(&proj, &buf)?;
                            buf.clear();
                            if tx.send(Ok(batch)).await.is_err() {
                                return Ok(());
                            }
                        }
                    }
                }
                if !buf.is_empty() {
                    let batch = batch_from_rows(&proj, &buf)?;
                    let _ = tx.send(Ok(batch)).await;
                }
                Ok(())
            }
            .await;
            let _ = sqlx::query("COMMIT").execute(&mut *conn).await;
            if let Err(e) = outcome {
                let _ = tx.send(Err(e)).await;
            }
        });
        Ok(Box::pin(ReceiverStream::new(rx)))
    }

    fn sql_dialect(&self) -> Dialect {
        Dialect::MySql
    }

    fn cursor_supported(&self) -> bool {
        !self.options.cursor_fallback
    }

    async fn has_index(&self, table: &TableRef, key: &[ColumnRef]) -> Result<bool, SourceError> {
        let key_col = key
            .first()
            .ok_or_else(|| SourceError::Config("key must not be empty".into()))?;
        let schema = Self::resolve_schema(table);
        let count = self
            .with_aggregate_timeout("has_index", async {
                let count: i64 = sqlx::query_scalar(
                    "SELECT CAST(COUNT(*) AS SIGNED) FROM information_schema.STATISTICS \
                     WHERE TABLE_SCHEMA = COALESCE(?, DATABASE()) \
                       AND TABLE_NAME = ? AND COLUMN_NAME = ? AND SEQ_IN_INDEX = 1",
                )
                .bind(schema)
                .bind(&table.table)
                .bind(key_col)
                .fetch_one(&self.pool)
                .await?;
                Ok::<i64, SourceError>(count)
            })
            .await?;
        Ok(count > 0)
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
            "SELECT CAST(COUNT(*) AS SIGNED) FROM {} WHERE {cond}",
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
    fn parses_date_key_text_like_value_conversion() {
        let date = NaiveDate::from_ymd_opt(2024, 5, 1).unwrap();
        let from_text = parse_key_text("date", "2024-05-01").unwrap();
        let from_value = KeyValue::from_value(&Value::Date(date)).unwrap();
        assert_eq!(from_text, KeyValue::String("2024-05-01".to_string()));
        assert_eq!(from_text, from_value);
    }
}
