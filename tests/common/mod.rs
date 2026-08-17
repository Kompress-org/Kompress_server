// tests/common/mod.rs

use rand::RngExt;
use rand::distr::Alphanumeric;
use server::auth::{jwt::Claims, middleware::AuthenticatedUser, rbac};
use sqlx::{Connection, Executor, PgConnection, PgPool, Row, postgres::PgPoolOptions};
use std::collections::HashMap;
use std::env;
use tonic::Request;
use uuid::Uuid;

pub struct SingleColumnAliasChange {
    pub profile_name: String,
    pub table_name: String,
    pub old_column_name: String,
    pub new_column_name: String,
}

pub async fn set_single_column_alias(
    pool: &PgPool,
    request: SingleColumnAliasChange,
) -> Result<common::proto::komp_ac::table_definition::SetColumnPresentationResponse, tonic::Status> {
    use common::proto::komp_ac::table_definition::{
        ColumnPresentation, SetColumnPresentationRequest,
    };

    let expected_row_version = sqlx::query_scalar::<_, i64>(
        r#"SELECT definition.row_revision
           FROM table_definitions definition
           JOIN schemas profile ON profile.id = definition.schema_id
           WHERE profile.name = $1 AND definition.table_name = $2"#,
    )
    .bind(&request.profile_name)
    .bind(&request.table_name)
    .fetch_optional(pool)
    .await
    .map_err(|error| tonic::Status::internal(error.to_string()))?
    .unwrap_or(1);
    let rows = sqlx::query(
        r#"SELECT column_definition.id, column_definition.display_name
           FROM table_definition_columns column_definition
           JOIN table_definitions definition
             ON definition.id = column_definition.table_definition_id
           JOIN schemas profile ON profile.id = definition.schema_id
           WHERE profile.name = $1 AND definition.table_name = $2
           ORDER BY column_definition.ordinal"#,
    )
    .bind(&request.profile_name)
    .bind(&request.table_name)
    .fetch_all(pool)
    .await
    .map_err(|error| tonic::Status::internal(error.to_string()))?;
    let columns = rows
        .into_iter()
        .map(|row| {
            let name: String = row.get("display_name");
            ColumnPresentation {
                column_id: row.get("id"),
                alias: if name == request.old_column_name {
                    request.new_column_name.clone()
                } else {
                    name
                },
            }
        })
        .collect();
    server::table_definition::set_column_presentation(
        pool,
        SetColumnPresentationRequest {
            profile_name: request.profile_name,
            table_name: request.table_name,
            columns,
            expected_row_version,
        },
    )
    .await
}

const ISOLATED_TEST_PROFILE_DESCRIPTION: &str = "__isolated_test_profile__";

pub fn superadmin_request<T>(message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.extensions_mut().insert(Claims {
        sub: Uuid::nil(),
        exp: i64::MAX,
        iat: 0,
        epoch: 0,
    });
    request.extensions_mut().insert(AuthenticatedUser {
        id: Uuid::nil(),
        role: rbac::SUPERADMIN.to_string(),
    });
    request
}

pub fn unique_profile_name() -> String {
    format!(
        "test_profile_{}_{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
        rand::rng()
            .sample_iter(&Alphanumeric)
            .take(8)
            .map(char::from)
            .collect::<String>()
            .to_lowercase()
    )
}

fn get_database_url() -> String {
    dotenvy::from_filename(".env_test").ok();
    env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL must be set")
}

async fn get_root_connection() -> PgConnection {
    PgConnection::connect(&get_database_url())
        .await
        .expect("Failed to create root connection to test database")
}

/// The primary test setup function.
/// Creates a new, unique schema and returns a connection pool that is scoped to that schema.
/// This is the key to test isolation.
pub async fn setup_isolated_db() -> PgPool {
    let mut root_conn = get_root_connection().await;

    // Make schema names more unique - include timestamp + random
    let schema_name = format!(
        "test_{}_{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
        rand::rng()
            .sample_iter(&Alphanumeric)
            .take(8)
            .map(char::from)
            .collect::<String>()
            .to_lowercase()
    );

    root_conn
        .execute(sqlx::AssertSqlSafe(format!(
            "CREATE SCHEMA \"{}\"",
            schema_name
        )))
        .await
        .unwrap_or_else(|_| panic!("Failed to create schema: {}", schema_name));

    let pool = PgPoolOptions::new()
        .max_connections(5)
        .after_connect(move |conn, _meta| {
            let schema_name = schema_name.clone();
            Box::pin(async move {
                conn.execute(sqlx::AssertSqlSafe(format!(
                    "SET search_path TO \"{}\", \"public\"",
                    schema_name
                )))
                .await?;
                Ok(())
            })
        })
        .connect(&get_database_url())
        .await
        .expect("Failed to create isolated pool");

    sqlx::migrate!()
        .run(&pool)
        .await
        .expect("Migrations failed in isolated schema");

    create_test_profile(&pool).await;

    pool
}

/// Compatibility alias for the old function name
/// This allows existing tests to continue working without modification
pub async fn setup_test_db() -> PgPool {
    setup_isolated_db().await
}

pub async fn test_profile_name(pool: &PgPool) -> String {
    sqlx::query_scalar("SELECT name FROM schemas WHERE description = $1")
        .bind(ISOLATED_TEST_PROFILE_DESCRIPTION)
        .fetch_one(pool)
        .await
        .expect("Isolated test profile must exist")
}

pub async fn create_test_profile(pool: &PgPool) -> String {
    let profile_name = unique_profile_name();
    let mut transaction = pool
        .begin()
        .await
        .expect("Failed to start isolated test profile transaction");
    sqlx::query("INSERT INTO schemas (name, description) VALUES ($1, $2)")
        .bind(&profile_name)
        .bind(ISOLATED_TEST_PROFILE_DESCRIPTION)
        .execute(&mut *transaction)
        .await
        .expect("Failed to create isolated test profile");
    transaction
        .execute(sqlx::AssertSqlSafe(format!(
            "CREATE SCHEMA \"{}\"",
            profile_name
        )))
        .await
        .expect("Failed to create isolated test profile schema");
    transaction
        .commit()
        .await
        .expect("Failed to commit isolated test profile");
    profile_name
}

pub async fn load_display_to_physical_map(
    pool: &PgPool,
    profile_name: &str,
    table_name: &str,
) -> HashMap<String, String> {
    sqlx::query(
        r#"
        SELECT tdc.display_name, tdc.physical_name
        FROM table_definition_columns tdc
        JOIN table_definitions td ON td.id = tdc.table_definition_id
        JOIN schemas s ON s.id = td.schema_id
        WHERE s.name = $1 AND td.table_name = $2
        ORDER BY tdc.ordinal
        "#,
    )
    .bind(profile_name)
    .bind(table_name)
    .fetch_all(pool)
    .await
    .unwrap()
    .into_iter()
    .map(|row| {
        (
            row.get::<String, _>("display_name"),
            row.get::<String, _>("physical_name"),
        )
    })
    .collect()
}

pub async fn resolve_db_column_name(
    pool: &PgPool,
    profile_name: &str,
    table_name: &str,
    display_name: &str,
) -> String {
    load_display_to_physical_map(pool, profile_name, table_name)
        .await
        .remove(display_name)
        .unwrap_or_else(|| display_name.to_string())
}

pub async fn resolve_db_column_names(
    pool: &PgPool,
    profile_name: &str,
    table_name: &str,
    display_names: &[&str],
) -> Vec<String> {
    let mappings = load_display_to_physical_map(pool, profile_name, table_name).await;
    display_names
        .iter()
        .map(|display_name| {
            mappings
                .get(*display_name)
                .cloned()
                .unwrap_or_else(|| (*display_name).to_string())
        })
        .collect()
}

/// Provision accounting and explicitly add the administrator-owned custom-rate table.
pub async fn provision_accounting(pool: &PgPool, profile_name: &str) {
    use server::accounting::{
        SUPPORTED_ACCOUNTING_CURRENCY, provision_accounts_system_table,
        provision_journal_system_table,
    };
    use server::quantity_ledger::provision_quantity_ledger_system_table;

    let mut tx = pool
        .begin()
        .await
        .expect("accounting provisioning transaction must start");
    let schema_id = sqlx::query_scalar::<_, i64>(
        r#"INSERT INTO schemas (name)
           VALUES ($1)
           ON CONFLICT (name) DO UPDATE SET name = EXCLUDED.name
           RETURNING id"#,
    )
    .bind(profile_name)
    .fetch_one(&mut *tx)
    .await
    .expect("accounting test profile must exist");
    provision_journal_system_table(
        &mut tx,
        schema_id,
        profile_name,
        Some(SUPPORTED_ACCOUNTING_CURRENCY),
    )
    .await
    .expect("accounting bundle must be provisioned");
    provision_quantity_ledger_system_table(&mut tx, schema_id, profile_name)
        .await
        .expect("quantity ledger must be provisioned");
    provision_accounts_system_table(&mut tx, schema_id, profile_name)
        .await
        .expect("account tracking must be provisioned");
    tx.commit()
        .await
        .expect("accounting provisioning must commit");

    use common::proto::komp_ac::table_definition::{
        ColumnDefinition, PostTableDefinitionRequest,
    };
    server::table_definition::post_table_definition(
        pool,
        PostTableDefinitionRequest {
            profile_name: profile_name.to_string(),
            table_name: "custom_exchange_rates".to_string(),
            columns: vec![
                ColumnDefinition { name: "rate_date".into(), field_type: "date".into(), ..Default::default() },
                ColumnDefinition { name: "currency".into(), field_type: "text".into(), ..Default::default() },
                ColumnDefinition { name: "units_per_eur".into(), field_type: "numeric".into(), ..Default::default() },
                ColumnDefinition { name: "note".into(), field_type: "text".into(), ..Default::default() },
            ],
            row_display_columns: vec!["currency".into(), "rate_date".into()],
            ..Default::default()
        },
    )
    .await
    .expect("admin custom-rate table must be created");
}
