//! The data database: big downloaded data (the Slovak company register) kept beside the
//! accounting database, on the same PostgreSQL server and with the same user. Dumps and
//! restores work on the accounting database only, so they never carry this data; it is
//! downloaded again when missing.

use std::time::Duration;

use sqlx::PgPool;
use sqlx::migrate::Migrator;
use sqlx::postgres::PgPoolOptions;

use crate::db::DatabaseConfig;

static MIGRATOR: Migrator = sqlx::migrate!("./migrations/data");

const DEFAULT_NAME: &str = "komp_ac_data";

/// The data database name: `RUST_DATA_DB_NAME`, or `komp_ac_data`. One data database serves
/// every accounting database on the server, so switching between them keeps the data.
pub fn name() -> String {
    std::env::var("RUST_DATA_DB_NAME").unwrap_or_else(|_| DEFAULT_NAME.to_string())
}

/// Opens the pool without connecting, so the server starts even when the data database is
/// unreachable; whatever reads it then reports the data as unavailable.
pub fn connect(config: &DatabaseConfig) -> Result<PgPool, String> {
    let name = name();
    if !crate::db::is_valid_database_identifier(&name) {
        return Err("RUST_DATA_DB_NAME must be a lowercase database name".into());
    }
    if name == config.database_name {
        return Err("RUST_DATA_DB_NAME must differ from RUST_DB_NAME".into());
    }
    Ok(PgPoolOptions::new()
        .max_connections(config.max_connections)
        .acquire_timeout(Duration::from_secs(3))
        .connect_lazy_with(config.for_database(name).connect_options()))
}

/// Creates the data database when it is missing and brings its schema up to date. Safe to
/// call repeatedly; the sync calls it before every run.
pub async fn prepare(accounting: &PgPool, data: &PgPool) -> anyhow::Result<()> {
    let name = name();
    let exists: bool =
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)")
            .bind(&name)
            .fetch_one(accounting)
            .await?;
    if !exists {
        // `connect` validated the identifier; CREATE DATABASE takes no bind parameters.
        let created = sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE \"{name}\"")))
            .execute(accounting)
            .await;
        match created {
            Ok(_) => tracing::info!(database = %name, "Created the data database"),
            // Another server created it in the meantime.
            Err(sqlx::Error::Database(error)) if error.code().as_deref() == Some("42P04") => {}
            Err(error) => return Err(error.into()),
        }
    }
    MIGRATOR.run(data).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    /// Typed text is folded in the accounting database and names in the data database, so
    /// both must fold the same way.
    #[test]
    fn fold_function_matches_the_core_definition() {
        fn function(sql: &str) -> &str {
            let start = sql.find("CREATE FUNCTION company_search_fold").unwrap();
            &sql[start..start + sql[start..].find("));").unwrap()]
        }
        assert_eq!(
            function(include_str!(
                "../migrations/data/20261110114837_companies_sk.sql"
            )),
            function(include_str!(
                "../migrations/20261110170303_company_search_fold.sql"
            )),
        );
    }

    #[sqlx::test(migrations = false)]
    async fn data_migrations_apply_to_an_empty_database(pool: sqlx::PgPool) {
        super::MIGRATOR.run(&pool).await.unwrap();
        let tables: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_tables WHERE schemaname = 'public'
                AND tablename IN ('sk_registry', 'sk_vat_items', 'sk_tax_items', 'sk_vat', 'sk_tax', 'sk_sync')",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(tables, 6);
    }
}
