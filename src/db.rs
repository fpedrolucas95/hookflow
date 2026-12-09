use anyhow::Result;
use sqlx::{
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous},
    SqlitePool,
};
use std::{path::Path, time::Duration};
pub async fn open(path: &Path) -> Result<SqlitePool> {
    let options = SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(true)
        .journal_mode(SqliteJournalMode::Wal)
        .synchronous(SqliteSynchronous::Full)
        .foreign_keys(true)
        .busy_timeout(Duration::from_secs(5));
    let pool = SqlitePoolOptions::new()
        .max_connections(4)
        .connect_with(options)
        .await?;
    migrate(&pool).await?;
    // Exclusive process lock is acquired before opening the DB.
    sqlx::query("UPDATE deliveries SET state=CASE WHEN attempts>=max_attempts THEN 'dead' ELSE 'pending' END, next_at=0, lease_token=NULL, lease_until=NULL, last_error='interrupted delivery; outcome unknown' WHERE state='running'").execute(&pool).await?;
    Ok(pool)
}
pub fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

async fn migrate(pool: &SqlitePool) -> Result<()> {
    let mut tx = pool.begin().await?;
    let version: i64 = sqlx::query_scalar("PRAGMA user_version")
        .fetch_one(&mut *tx)
        .await?;
    if version > 3 {
        anyhow::bail!("database schema is newer than this HookFlow binary");
    }
    if version == 0 {
        let existing: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%'",
        )
        .fetch_one(&mut *tx)
        .await?;
        if existing != 0 {
            anyhow::bail!("unversioned database; use a new database path");
        }
        sqlx::raw_sql(include_str!("../schema.sql"))
            .execute(&mut *tx)
            .await?;
        sqlx::raw_sql(include_str!("../migrations/0001_rc3.sql"))
            .execute(&mut *tx)
            .await?;
        sqlx::query("PRAGMA user_version = 1")
            .execute(&mut *tx)
            .await?;
    }
    if version < 2 {
        sqlx::raw_sql(include_str!("../migrations/0002_rc4_capacity.sql"))
            .execute(&mut *tx)
            .await?;
        sqlx::query("PRAGMA user_version = 2")
            .execute(&mut *tx)
            .await?;
    }
    if version < 3 {
        sqlx::raw_sql(include_str!("../migrations/0003_rc4_isolation.sql"))
            .execute(&mut *tx)
            .await?;
        sqlx::query("PRAGMA user_version = 3")
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await?;
    Ok(())
}
