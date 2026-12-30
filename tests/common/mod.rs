#![allow(dead_code)]

use std::sync::Arc;

use dbchunk::source::postgres::PgSource;
use dbchunk::source::{ColumnRef, Source};
use tokio::sync::OnceCell;

pub fn database_url() -> String {
    std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgresql://postgres:pg@localhost:5432/postgres".to_string())
}

static INIT: OnceCell<()> = OnceCell::const_new();

pub async fn ensure_fixtures() {
    INIT.get_or_init(|| async {
        let pool = sqlx::PgPool::connect(&database_url())
            .await
            .expect("connect to postgres (is the pg container running?)");
        sqlx::raw_sql(include_str!("../fixtures/init.sql"))
            .execute(&pool)
            .await
            .expect("load fixtures");
    })
    .await;
}

pub async fn pg_source() -> PgSource {
    ensure_fixtures().await;
    PgSource::new(&database_url())
        .await
        .expect("create PgSource")
}

pub async fn pg_arc() -> Arc<dyn Source> {
    Arc::new(pg_source().await)
}

pub fn key() -> Vec<ColumnRef> {
    vec!["id".to_string()]
}

pub fn value_cols() -> Vec<ColumnRef> {
    vec!["name".to_string(), "amount".to_string(), "f".to_string()]
}

use dbchunk::plan::{Columns, Mode, PartitionStrategy, Partitioning, Plan, SourceSpec, Tolerance};

pub fn base_plan(source_table: &str, target_table: &str) -> Plan {
    Plan {
        source: SourceSpec::new(database_url(), source_table),
        target: SourceSpec::new(database_url(), target_table),
        key: key(),
        columns: Columns::All,
        mode: Mode::Strict,
        tolerances: Tolerance::default(),
        partitioning: Partitioning {
            strategy: PartitionStrategy::None,
            count: 1,
            boundaries: Vec::new(),
        },
        batch_size: 1000,
        parallelism: 2,
        max_group_size: 10000,
        allow_null_key: false,
        statement_timeout_ms: None,
        aggregate_timeout_ms: 30_000,
    }
}
