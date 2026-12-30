//! Collector reads with a read-only role (M7 T14). Uses a throwaway database
//! and a throwaway role on the compose `orchestration-db` service.
//!
//! Run: cargo test -p ro-store --test diag_pg -- --ignored

use ro_common::Secret;
use ro_store::{PgStore, StoreSettings, diag};
use sqlx::{Connection, Executor, PgConnection, postgres::PgConnectOptions};

const ADMIN_PASSWORD: &str = "postgres-dev-password";

fn port() -> u16 {
    std::env::var("RO_ORCH_PG_PORT").ok().and_then(|p| p.parse().ok()).unwrap_or(5442)
}

async fn admin(db: &str) -> PgConnection {
    let url = format!("postgres://postgres:{ADMIN_PASSWORD}@localhost:{}/{db}", port());
    PgConnection::connect(&url).await.expect("orchestration-db is not reachable")
}

#[tokio::test]
#[ignore = "needs the compose orchestration-db"]
async fn t14_read_only_role_reads_the_catalog_and_cannot_mutate() {
    let id = std::process::id();
    let (db, role) = (format!("ro_diag_test_{id}"), format!("ro_collector_t{id}"));
    admin("postgres")
        .await
        .execute(sqlx::AssertSqlSafe(format!("CREATE DATABASE {db}")))
        .await
        .unwrap();
    let settings = StoreSettings {
        host: "localhost".into(),
        port: port(),
        database: db.clone(),
        user: "postgres".into(),
        password: None,
        connect_timeout_ms: 2_000,
        statement_timeout_ms: 3_000,
        max_connections: 2,
    };
    let store = PgStore::connect_lazy(&settings, Some(&Secret::new(ADMIN_PASSWORD)));
    store.migrate().await.unwrap();
    store.close().await;
    let mut conn = admin(&db).await;
    for sql in [
        format!("CREATE ROLE {role} LOGIN PASSWORD 't14'"),
        format!("ALTER ROLE {role} SET default_transaction_read_only = on"),
        format!("GRANT SELECT ON ALL TABLES IN SCHEMA public TO {role}"),
    ] {
        conn.execute(sqlx::AssertSqlSafe(sql)).await.unwrap();
    }

    let options = PgConnectOptions::new()
        .host("localhost")
        .port(port())
        .database(&db)
        .username(&role)
        .password("t14");
    let pool = diag::pool(options, 2_000);
    let snapshot = diag::catalog(&pool, 2_000).await.expect("catalog read");
    assert_eq!(snapshot.pending.get("command_ready"), Some(&(0, None)));
    assert!(snapshot.pipelines.is_empty());

    let write = sqlx::query("UPDATE pipelines SET desired_state = 'stopped'").execute(&pool).await;
    assert!(write.is_err(), "read-only default must refuse writes");
    let mut tx = pool.begin().await.unwrap();
    tx.execute("SET TRANSACTION READ WRITE").await.unwrap();
    let write = tx.execute("DELETE FROM commands").await;
    assert!(write.unwrap_err().to_string().contains("permission denied"));
    drop(tx);
    pool.close().await;

    let mut conn = admin("postgres").await;
    conn.execute(sqlx::AssertSqlSafe(format!("DROP DATABASE {db} WITH (FORCE)"))).await.unwrap();
    conn.execute(sqlx::AssertSqlSafe(format!("DROP ROLE {role}"))).await.unwrap();
}
