use std::sync::Arc;

use dbchunk::source::postgres::PgSource;
use dbchunk::source::{ColumnRef, Dialect, KeyRange, Source, TableRef};
use futures::StreamExt;
use tokio::sync::OnceCell;

fn database_url() -> String {
    std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgresql://postgres:pg@localhost:5432/postgres".to_string())
}

static INIT: OnceCell<()> = OnceCell::const_new();

async fn pg() -> PgSource {
    INIT.get_or_init(|| async {
        let pool = sqlx::PgPool::connect(&database_url())
            .await
            .expect("connect to postgres (is the pg container running?)");
        sqlx::raw_sql(include_str!("fixtures/init.sql"))
            .execute(&pool)
            .await
            .expect("load fixtures");
    })
    .await;
    PgSource::new(&database_url())
        .await
        .expect("create PgSource")
}

fn t1() -> TableRef {
    TableRef::new("t1", None)
}

fn t2() -> TableRef {
    TableRef::new("t2", None)
}

fn id_key() -> Vec<ColumnRef> {
    vec!["id".to_string()]
}

fn all_value_cols() -> Vec<ColumnRef> {
    vec!["name".to_string(), "amount".to_string(), "f".to_string()]
}

#[tokio::test]
async fn count_t1_is_10000() {
    let src = pg().await;
    let count = src.count(&t1(), None, &id_key()).await.unwrap();
    assert_eq!(count, 10000);
}

#[tokio::test]
async fn count_with_range() {
    let src = pg().await;
    let range = KeyRange::new(
        dbchunk::diff::KeyValue::Int(1),
        dbchunk::diff::KeyValue::Int(101),
    );
    let count = src.count(&t1(), Some(&range), &id_key()).await.unwrap();
    assert_eq!(count, 100);
}

#[tokio::test]
async fn minmax_returns_1_10000() {
    let src = pg().await;
    let (min, max) = src.minmax(&t1(), &id_key()).await.unwrap();
    assert_eq!(min, dbchunk::diff::KeyValue::Int(1));
    assert_eq!(max, dbchunk::diff::KeyValue::Int(10000));
}

#[tokio::test]
async fn metadata_lists_columns() {
    let src = pg().await;
    let meta = src.metadata(&t1()).await.unwrap();
    let names = meta.column_names();
    assert_eq!(names, vec!["id", "name", "amount", "f"]);
    assert_eq!(meta.column_type("id"), Some("integer"));
    assert_eq!(meta.column_type("amount"), Some("numeric"));
    assert!(meta.primary_key.is_empty()); // fixture has no PK
    assert_eq!(src.sql_dialect(), Dialect::Postgres);
}

#[tokio::test]
async fn stream_range_batches_of_1000() {
    let src = pg().await;
    let stream = src
        .stream_range(&t1(), None, &id_key(), &all_value_cols(), 1000)
        .await
        .unwrap();
    let batches: Vec<_> = stream.collect().await;
    assert_eq!(batches.len(), 10);
    let mut total = 0usize;
    for b in &batches {
        let b = b.as_ref().unwrap();
        assert_eq!(b.num_rows(), 1000);
        assert_eq!(b.num_columns(), 4);
        total += b.num_rows();
    }
    assert_eq!(total, 10000);
}

#[tokio::test]
async fn hash_is_deterministic() {
    let src = pg().await;
    let range = KeyRange::new(
        dbchunk::diff::KeyValue::Int(1),
        dbchunk::diff::KeyValue::Int(101),
    );
    let h1 = src
        .hash(&t1(), Some(&range), &id_key(), &all_value_cols())
        .await
        .unwrap();
    let h2 = src
        .hash(&t1(), Some(&range), &id_key(), &all_value_cols())
        .await
        .unwrap();
    assert_eq!(h1, h2);
    let h3 = src
        .hash(&t2(), Some(&range), &id_key(), &all_value_cols())
        .await
        .unwrap();
    assert_ne!(h1, h3);
}

#[tokio::test]
async fn source_is_object_safe() {
    let src: Arc<dyn Source> = Arc::new(pg().await);
    let count = src.count(&t1(), None, &id_key()).await.unwrap();
    assert_eq!(count, 10000);
}
