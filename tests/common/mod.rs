use server::db::DatabaseContext;
// tests/common/mod.rs

use common::cell_input::value_writes;
use rand::RngExt;
use rand::distr::Alphanumeric;
use server::auth::{jwt::Claims, middleware::AuthenticatedUser, rbac};
use sqlx::{
    Connection, Executor, PgConnection, Row,
    postgres::{PgConnectOptions, PgPoolOptions},
};
use std::collections::HashMap;
use std::env;
use std::future::Future;
use std::pin::Pin;
use std::str::FromStr;
use std::sync::OnceLock;
use tonic::Request;
use uuid::Uuid;

pub struct SingleColumnAliasChange {
    pub profile_name: String,
    pub table_name: String,
    pub old_column_name: String,
    pub new_column_name: String,
}

pub async fn set_single_column_alias(
    pool: &DatabaseContext,
    request: SingleColumnAliasChange,
) -> Result<common::proto::kompress::table_definition::SetColumnPresentationResponse, tonic::Status>
{
    use common::proto::kompress::table_definition::{
        ColumnPresentation, SetColumnPresentationRequest,
    };

    let expected_table_revision = sqlx::query_scalar::<_, i64>(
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
            expected_table_revision,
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

pub async fn data_writer(pool: &sqlx::PgPool, profile: &str) -> Uuid {
    use rbac::action;
    sqlx::query("INSERT INTO roles (name, kind, built_in) VALUES ('row_writer', 'data', FALSE) ON CONFLICT DO NOTHING")
        .execute(pool).await.unwrap();
    sqlx::query(
        "INSERT INTO role_permissions (role, object, action)
         SELECT 'row_writer', $1, unnest($2::text[]) ON CONFLICT DO NOTHING",
    )
    .bind(rbac::profile_object(profile))
    .bind(&[action::READ, action::INSERT, action::UPDATE, action::DELETE][..])
    .execute(pool).await.unwrap();
    let actor = sqlx::query_scalar(
        "INSERT INTO users (username, role, timezone, phone_country)
         VALUES ('row_writer', 'row_writer', 'Europe/Bratislava', 'SK')
         ON CONFLICT (username) DO UPDATE SET role = EXCLUDED.role RETURNING id",
    ).fetch_one(pool).await.unwrap();
    let _ = rbac::init_rbac(pool).await;
    rbac::reload(pool).await.unwrap();
    actor
}

pub async fn seal_test_rows(pool: &sqlx::PgPool, profile: &str, table: &str, rows: &[i64]) {
    use server::tables_data::row_locks::{RowLockLevel, RowLockSpec, acquire_row_locks_batch_in_tx};

    let mut tx = pool.begin().await.unwrap();
    let target = server::catalog::shared::table_resolution::resolve_visible_table(&mut *tx, profile, table).await.unwrap();
    acquire_row_locks_batch_in_tx(
        &mut tx, target.schema_id, target.table_definition_id, rows,
        &RowLockSpec {
            owner_module: "tests".into(), owner_ref: "approval".into(), lock_level: RowLockLevel::Sealed,
            locked_columns: Vec::new(), locked_by: None, reason: String::new(),
        },
    ).await.unwrap();
    tx.commit().await.unwrap();
}

pub async fn reviewed_unlock(
    pool: &DatabaseContext, profile: &str, table: &str, id: i64, revision: i64, retired: bool,
) {
    use common::proto::kompress::tables_data::{RecordLifecycleActionRequest, tables_data_server::TablesData};
    let actor = data_writer(pool, profile).await;
    let (indexer_tx, _rx) = tokio::sync::mpsc::channel(8);
    let service = server::tables_data::grpc::TablesDataService { db_pool: pool.clone(), indexer_tx };
    let request = |preview_token| {
        let mut request = tonic::Request::new(RecordLifecycleActionRequest {
            profile_name: profile.into(), table_name: table.into(), id, expected_revision: revision,
            preview_token, ..Default::default()
        });
        request.extensions_mut().insert(server::auth::jwt::Claims { sub: actor, exp: i64::MAX, iat: 0, epoch: 0 });
        request
    };
    if retired {
        let preview = service.preview_restore_record(request(String::new())).await.unwrap().into_inner();
        service.restore_record(request(preview.preview_token)).await.unwrap();
    } else {
        let preview = service.preview_unlock_record_manually(request(String::new())).await.unwrap().into_inner();
        service.unlock_record_manually(request(preview.preview_token)).await.unwrap();
    }
}

pub async fn reviewed_update(
    pool: &DatabaseContext,
    update: common::proto::kompress::tables_data::PutTableDataRequest,
) -> Result<common::proto::kompress::tables_data::PutTableDataResponse, tonic::Status> {
    use common::proto::kompress::tables_data::{
        OwnerMoveReview, PutTableDataConfirmedRequest, tables_data_server::TablesData,
    };
    let actor = data_writer(pool, &update.profile_name).await;
    let (indexer_tx, _receiver) = tokio::sync::mpsc::channel(8);
    let service = server::tables_data::grpc::TablesDataService { db_pool: pool.clone(), indexer_tx };
    let request = |preview_token| {
        let mut request = Request::new(PutTableDataConfirmedRequest {
            update: Some(update.clone()),
            owner_move: Some(OwnerMoveReview { preview_token, ..Default::default() }),
            ..Default::default()
        });
        request.extensions_mut().insert(Claims { sub: actor, exp: i64::MAX, iat: 0, epoch: 0 });
        request
    };
    let preview = service.preview_owner_move(request(String::new())).await?.into_inner();
    service.put_table_data_confirmed(request(preview.preview_token)).await.map(tonic::Response::into_inner)
}

pub fn unique_profile_name() -> String {
    format!(
        "test_profile_{}_{}",
        jiff::Timestamp::now().as_nanosecond(),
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

type DatabaseCleanup = Pin<Box<dyn Future<Output = ()> + Send>>;

fn database_cleanup_sender() -> &'static tokio::sync::mpsc::UnboundedSender<DatabaseCleanup> {
    static SENDER: OnceLock<tokio::sync::mpsc::UnboundedSender<DatabaseCleanup>> = OnceLock::new();

    SENDER.get_or_init(|| {
        let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel::<DatabaseCleanup>();
        std::thread::Builder::new()
            .name("test-database-cleanup".into())
            .spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("Failed to create test database cleanup runtime");
                runtime.block_on(async move {
                    while let Some(cleanup) = receiver.recv().await {
                        tokio::spawn(cleanup);
                    }
                });
            })
            .expect("Failed to start test database cleanup thread");
        sender
    })
}

fn register_database_cleanup(pool: &DatabaseContext, database_name: String) {
    let close_event = pool.close_event();
    database_cleanup_sender()
        .send(Box::pin(async move {
            close_event.await;
            let mut root_conn = get_root_connection().await;
            root_conn
                .execute(sqlx::AssertSqlSafe(format!(
                    "DROP DATABASE IF EXISTS \"{}\" WITH (FORCE)",
                    database_name
                )))
                .await
                .unwrap_or_else(|error| {
                    panic!("Failed to drop isolated test database {database_name}: {error}")
                });
        }))
        .unwrap_or_else(|_| panic!("Failed to register isolated test database cleanup"));
}

/// Prepares the database of a `#[sqlx::test]` the way the server does at start:
/// the tables of every module exist before anything is switched on.
pub async fn start_like_server(pool: sqlx::PgPool) -> DatabaseContext {
    server::app::install_exchange_rate_sources().expect("Exchange-rate sources must install");
    server::db::migrate(&pool).await.expect("The start of the server must prepare the database");
    DatabaseContext::uncached(pool)
}

/// The primary test setup function.
/// Creates a new, unique database and returns a connection pool scoped to that database.
/// This is the key to test isolation.
pub async fn setup_isolated_db() -> DatabaseContext {
    setup_isolated_db_with_max_connections(5).await
}

pub async fn close_isolated_db_and_wait(pool: &DatabaseContext) {
    let database_name: String = sqlx::query_scalar("SELECT current_database()")
        .fetch_one(pool)
        .await
        .expect("Read the isolated test database name");
    assert!(database_name.starts_with(&format!("kompress_test_{}_", std::process::id())));
    pool.close().await;
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let mut connection = get_root_connection().await;
        loop {
            let exists: bool =
                sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)")
                    .bind(&database_name)
                    .fetch_one(&mut connection)
                    .await
                    .expect("Check isolated database cleanup");
            if !exists {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!("Cleanup did not finish for isolated test database {database_name}")
    });
}

pub async fn setup_isolated_db_with_max_connections(max_connections: u32) -> DatabaseContext {
    server::app::install_exchange_rate_sources().expect("Exchange-rate sources must install");
    let mut root_conn = get_root_connection().await;

    let database_name = format!(
        "kompress_test_{}_{}_{}",
        std::process::id(),
        jiff::Timestamp::now().as_nanosecond(),
        rand::rng()
            .sample_iter(&Alphanumeric)
            .take(8)
            .map(char::from)
            .collect::<String>()
            .to_lowercase()
    );

    root_conn
        .execute(sqlx::AssertSqlSafe(format!(
            "CREATE DATABASE \"{}\"",
            database_name
        )))
        .await
        .unwrap_or_else(|error| {
            panic!("Failed to create isolated test database {database_name}: {error}")
        });

    let connect_options = PgConnectOptions::from_str(&get_database_url())
        .expect("TEST_DATABASE_URL must be a valid PostgreSQL URL")
        .database(&database_name);

    let pool_result = PgPoolOptions::new()
        .max_connections(max_connections)
        .connect_with(connect_options)
        .await;
    let pool = match pool_result {
        Ok(pool) => DatabaseContext::uncached(pool),
        Err(error) => {
            root_conn
                .execute(sqlx::AssertSqlSafe(format!(
                    "DROP DATABASE IF EXISTS \"{}\" WITH (FORCE)",
                    database_name
                )))
                .await
                .unwrap_or_else(|drop_error| {
                    panic!(
                        "Failed to connect to isolated test database {database_name}: {error}; \
                         cleanup also failed: {drop_error}"
                    )
                });
            panic!("Failed to connect to isolated test database {database_name}: {error}");
        }
    };
    register_database_cleanup(&pool, database_name);

    use futures::FutureExt;
    let initialized = std::panic::AssertUnwindSafe(async {
        sqlx::migrate!()
            .run(pool.pool())
            .await
            .expect("Migrations failed in isolated database");

        create_test_profile(&pool).await;
    })
    .catch_unwind()
    .await;
    if let Err(panic) = initialized {
        close_isolated_db_and_wait(&pool).await;
        std::panic::resume_unwind(panic);
    }

    pool
}

pub async fn test_profile_name(pool: &DatabaseContext) -> String {
    sqlx::query_scalar("SELECT name FROM schemas WHERE description = $1")
        .bind(ISOLATED_TEST_PROFILE_DESCRIPTION)
        .fetch_one(pool)
        .await
        .expect("Isolated test profile must exist")
}

pub async fn create_test_profile(pool: &DatabaseContext) -> String {
    let profile_name = unique_profile_name();
    // Creating a table asks the connections too, as on a started server.
    server::db::migrate_modules(pool.pool(), &["accounting".into(), "exchange_rates".into(), "connect_tables".into()])
        .await
        .expect("Failed to migrate isolated test modules");
    let mut transaction = pool
        .begin()
        .await
        .expect("Failed to start isolated test profile transaction");
    sqlx::query(
        "INSERT INTO schemas (name, description, accounting_currency) \
         VALUES ($1, $2, 'EUR')",
    )
    .bind(&profile_name)
    .bind(ISOLATED_TEST_PROFILE_DESCRIPTION)
    .execute(&mut *transaction)
    .await
    .expect("Failed to create isolated test profile");
    sqlx::query(
        r#"INSERT INTO profile_modules (scope_name, module_id)
           VALUES ($1, 'accounting'), ($1, 'exchange_rates')"#,
    )
    .bind(&profile_name)
    .execute(&mut *transaction)
    .await
    .expect("Failed to select isolated test modules");
    let schema_id = sqlx::query_scalar::<_, i64>("SELECT id FROM schemas WHERE name = $1")
        .bind(&profile_name)
        .fetch_one(&mut *transaction)
        .await
        .expect("Failed to load isolated test profile");
    transaction
        .execute(sqlx::AssertSqlSafe(format!(
            "CREATE SCHEMA \"{}\"",
            profile_name
        )))
        .await
        .expect("Failed to create isolated test profile schema");
    server::ledgers::numeric::provision_quantity_ledger_system_table(
        &mut transaction,
        schema_id,
        &profile_name,
    )
    .await
    .expect("Failed to provision isolated test quantity ledger");
    server::modules::exchange_rates::provision_profile(&mut transaction, schema_id, &profile_name)
        .await
        .expect("Failed to provision isolated exchange-rate module");
    sqlx::query(
        r#"INSERT INTO rate_sources (schema_id, foreign_currency, source_id, is_default)
           SELECT $1, currency, 'ecb', TRUE FROM unnest(ARRAY[
             'AUD','BGN','BRL','CAD','CHF','CNY','CZK','DKK','GBP','HKD','HUF',
             'IDR','ILS','INR','ISK','JPY','KRW','MXN','MYR','NOK','NZD','PHP',
             'PLN','RON','SEK','SGD','THB','TRY','USD','ZAR'
           ]) currency"#,
    )
    .bind(schema_id)
    .execute(&mut *transaction)
    .await
    .expect("Failed to enable isolated test currency sources");
    sqlx::query(
        r#"INSERT INTO exchange_rate_coverage (
               source_id, accounting_currency, foreign_currency, status,
               verified_from_date, verified_through_date, completed_at
           )
           SELECT 'ecb', 'EUR', currency, 'complete',
                  DATE '1999-01-04', DATE '9999-12-31', CURRENT_TIMESTAMP
           FROM (SELECT foreign_currency AS currency FROM rate_sources
           WHERE schema_id = $1
           ) enabled
           ON CONFLICT (source_id, accounting_currency, foreign_currency) DO NOTHING"#,
    )
    .bind(schema_id)
    .execute(&mut *transaction)
    .await
    .expect("Failed to cover isolated test currencies");
    transaction
        .commit()
        .await
        .expect("Failed to commit isolated test profile");
    profile_name
}

pub async fn load_display_to_physical_map(
    pool: &DatabaseContext,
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
    pool: &DatabaseContext,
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
    pool: &DatabaseContext,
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

pub async fn enable_profile_modules(pool: &DatabaseContext, profile_name: &str, modules: &[&str]) {
    use common::proto::kompress::table_definition::{
        GetModuleConfigurationRequest, ModuleScope, SetModuleConfigurationRequest, module_scope,
        table_definition_server::TableDefinition,
    };
    use server::auth::error::AuthError;
    use server::table_definition::grpc::TableDefinitionService;

    let mut transaction = pool
        .begin()
        .await
        .expect("test profile fixture transaction must start");
    let schema_id = sqlx::query_scalar::<_, i64>(
        "INSERT INTO schemas (name, accounting_currency) VALUES ($1, 'EUR') ON CONFLICT (name) DO NOTHING RETURNING id",
    )
    .bind(profile_name)
    .fetch_optional(&mut *transaction)
    .await
    .expect("test profile metadata must exist before module activation");
    let schema_id = match schema_id {
        Some(schema_id) => schema_id,
        None => sqlx::query_scalar::<_, i64>("SELECT id FROM schemas WHERE name = $1")
            .bind(profile_name)
            .fetch_one(&mut *transaction)
            .await
            .expect("existing test profile metadata must be readable"),
    };
    server::ledgers::numeric::provision_quantity_ledger_system_table(
        &mut transaction,
        schema_id,
        profile_name,
    )
    .await
    .expect("test profile must have its managed quantity ledger");
    transaction
        .commit()
        .await
        .expect("test profile fixture must commit");

    match rbac::init_rbac(pool).await {
        Ok(()) => {}
        Err(AuthError::ConfigError(message)) if message == "RBAC already initialized" => {}
        Err(error) => panic!("module fixture RBAC initialization failed: {error}"),
    }
    let service = TableDefinitionService::new(pool.clone());
    let scope = Some(ModuleScope {
        target: Some(module_scope::Target::ProfileName(profile_name.to_string())),
    });
    let configuration = service
        .get_module_configuration(superadmin_request(GetModuleConfigurationRequest {
            scope: scope.clone(),
        }))
        .await
        .expect("test profile module configuration must be readable")
        .into_inner();
    let mut enabled_modules = configuration.selected_modules;
    for module in modules {
        if !enabled_modules
            .iter()
            .any(|selected| selected.as_str() == *module)
        {
            enabled_modules.push((*module).to_string());
        }
    }
    service
        .set_module_configuration(superadmin_request(SetModuleConfigurationRequest {
            data_access_updates: Vec::new(),
            accounting_currency: String::new(),
            scope,
            enabled_modules,
        }))
        .await
        .expect("test profile modules must be activated through the production API");
}

pub async fn configure_accounting_dates_fixture(
    pool: &DatabaseContext,
    profile_name: &str,
    period_start: &str,
    period_end: &str,
) {
    use common::proto::kompress::accounting::{
        AccountingPeriodType, ConfigureAccountingPeriodRequest,
    };

    server::modules::accounting::configure_accounting_period(
        pool,
        ConfigureAccountingPeriodRequest {
            profile_name: profile_name.to_string(),
            period_start: period_start.to_string(),
            period_end: period_end.to_string(),
            period_type: AccountingPeriodType::Partial.into(),
            previous_period_id: None,
        },
    )
    .await
    .expect("test profile accounting dates must configure");
}

pub async fn publish_ecb_rate(pool: &DatabaseContext, date: &str, currency: &str, units_per_eur: &str) {
    use jiff_sqlx::ToSqlx;
    let payload_hash = "a".repeat(64);
    let date = date.parse::<jiff::civil::Date>().unwrap().to_sqlx();
    let batch: i64 = sqlx::query_scalar(
        "INSERT INTO rate_imports (source_id, requested_from, requested_through, endpoint)
         VALUES ('ecb', $1, $1, 'test') RETURNING id",
    )
    .bind(date)
    .fetch_one(pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO official_rates (
             source_id, rate_date, accounting_currency, accounting_units,
             foreign_currency, foreign_units, source_record_key,
             source_payload_hash, observation_hash, import_batch_id
         )
         VALUES ('ecb', $1, 'EUR', 1, $2, $3, $1::TEXT || ':' || $2, $4, $5, $6)",
    )
    .bind(date)
    .bind(currency)
    .bind(units_per_eur.parse::<rust_decimal::Decimal>().unwrap())
    .bind(&payload_hash)
    .bind(format!("{batch:064x}"))
    .bind(batch)
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE rate_imports
         SET status = 'succeeded', completed_at = CURRENT_TIMESTAMP,
             verified_through_date = requested_through, source_payload_hash = $2,
             observation_count = 1, inserted_observation_count = 1
         WHERE id = $1",
    )
    .bind(batch)
    .bind(payload_hash)
    .execute(pool)
    .await
    .unwrap();
}

/// Writes currency sources through the ordinary record API, skipping ones the
/// profile already uses as its default.
pub async fn configure_rate_sources_fixture(pool: &DatabaseContext, profile_name: &str) {
    use common::proto::kompress::tables_data::PostTableDataRequest;
    use common::proto::kompress::common::{CellValue as Value, cell_value::Kind};

    let (indexer, _receiver) = tokio::sync::mpsc::channel(8);
    for currency in ["CZK", "USD"] {
        let configured: bool = sqlx::query_scalar(
            r#"SELECT EXISTS (SELECT 1 FROM rate_sources binding
               JOIN schemas profile ON profile.id = binding.schema_id
               WHERE profile.name = $1 AND binding.foreign_currency = $2
                 AND binding.source_id = 'ecb' AND binding.is_default AND binding.deleted = FALSE)"#,
        )
        .bind(profile_name)
        .bind(currency)
        .fetch_one(pool)
        .await
        .expect("test profile currency sources must be readable");
        if configured {
            continue;
        }
        let text = |value: &str| Value {
            kind: Some(Kind::Text(value.into())),
        };
        server::tables_data::post_table_data(
            pool,
            PostTableDataRequest {
                profile_name: profile_name.to_string(),
                table_name: "rate_sources".into(),
                data: value_writes([
                    ("foreign_currency".into(), text(currency)),
                    ("source_id".into(), text("ecb")),
                    (
                        "is_default".into(),
                        Value {
                            kind: Some(Kind::Boolean(true)),
                        },
                    ),
                ]),
            },
            &indexer,
        )
        .await
        .expect("test profile default currency source must configure");
    }
}

/// Provision accounting and explicitly add the administrator-owned custom-rate table.
pub async fn provision_accounting(pool: &DatabaseContext, profile_name: &str) {
    use common::proto::kompress::table_definition::{ColumnDefinition, PostTableDefinitionRequest};

    enable_profile_modules(pool, profile_name, &["accounting", "exchange_rates"]).await;

    // These isolated fixtures insert profile metadata directly instead of using
    // the normal first-table profile creation path. Restore the production
    // invariant that every profile already owns its managed quantity ledger.
    let schema_id = sqlx::query_scalar::<_, i64>("SELECT id FROM schemas WHERE name = $1")
        .bind(profile_name)
        .fetch_optional(pool)
        .await
        .expect("test profile metadata must be readable");
    if let Some(schema_id) = schema_id {
        let mut transaction = pool
            .begin()
            .await
            .expect("quantity-ledger fixture transaction must start");
        server::ledgers::numeric::provision_quantity_ledger_system_table(
            &mut transaction,
            schema_id,
            profile_name,
        )
        .await
        .expect("test profile must have its normal managed quantity ledger");
        transaction
            .commit()
            .await
            .expect("quantity-ledger fixture must commit");
    }

    let has_catalog = sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS (
               SELECT 1
               FROM profile_account_definitions account_definition
               JOIN schemas profile ON profile.id = account_definition.schema_id
               WHERE profile.name = $1
           )"#,
    )
    .bind(profile_name)
    .fetch_one(pool)
    .await
    .expect("account catalogue metadata must be readable");
    if !has_catalog {
        server::table_definition::post_table_definition(
            pool,
            PostTableDefinitionRequest {
                profile_name: profile_name.to_string(),
                table_name: "chart_of_accounts".to_string(),
                accounting_currency: "EUR".to_string(),
                rate_source_id: "ecb".to_string(),
                foreign_currencies: vec!["CZK".to_string(), "USD".to_string()],
                columns: vec![ColumnDefinition {
                    name: "account".to_string(),
                    field_type: "account".to_string(),
                    ..Default::default()
                }],
                row_display_columns: vec!["account".to_string()],
                ..Default::default()
            },
        )
        .await
        .expect("dynamic account catalogue must provision accounting");
    }

    use common::proto::kompress::table_definition::CreateCustomExchangeRatesTableRequest;
    let has_custom_rates = sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS (
               SELECT 1
               FROM table_definitions definition
               JOIN schemas profile ON profile.id = definition.schema_id
               WHERE profile.name = $1
                 AND definition.table_name = 'custom_rates'
                 AND definition.deleted = FALSE
           )"#,
    )
    .bind(profile_name)
    .fetch_one(pool)
    .await
    .expect("custom-rate metadata must be readable");
    if !has_custom_rates {
        server::table_definition::create_custom_exchange_rates_table(
            pool,
            CreateCustomExchangeRatesTableRequest {
                profile_name: profile_name.to_string(),
            },
        )
        .await
        .expect("admin custom-rate table must be created");
    }
}

pub struct AccountFixture {
    pub profile_name: String,
    pub account: String,
    pub denomination_currency: String,
}

pub struct TestAccount {
    pub id: i64,
    pub account: String,
    pub denomination_currency: String,
}

pub async fn create_account_fixture(
    pool: &DatabaseContext,
    request: AccountFixture,
) -> Result<TestAccount, tonic::Status> {
    use common::proto::kompress::tables_data::PostTableDataRequest;
    use common::proto::kompress::common::{CellValue as Value, cell_value::Kind};
    use server::search::IndexCommand;

    let profile_currency = sqlx::query_scalar::<_, Option<String>>(
        "SELECT accounting_currency FROM schemas WHERE name = $1",
    )
    .bind(&request.profile_name)
    .fetch_optional(pool)
    .await
    .map_err(|error| tonic::Status::internal(error.to_string()))?
    .flatten()
    .ok_or_else(|| tonic::Status::failed_precondition("Profile accounting currency is missing"))?;
    let denomination_currency = if request.denomination_currency.is_empty() {
        profile_currency.clone()
    } else {
        request.denomination_currency.to_ascii_uppercase()
    };

    let mut data = HashMap::from([(
        "account".to_string(),
        Value {
            kind: Some(Kind::Text(request.account.clone())),
        },
    )]);
    if denomination_currency != profile_currency {
        data.insert(
            "Account currency".to_string(),
            Value {
                kind: Some(Kind::Text(denomination_currency.clone())),
            },
        );
    }
    let (indexer_tx, _indexer_rx) = tokio::sync::mpsc::channel::<IndexCommand>(8);
    server::tables_data::post_table_data(
        pool,
        PostTableDataRequest {
            profile_name: request.profile_name.clone(),
            table_name: "chart_of_accounts".to_string(),
            data: value_writes(data),
        },
        &indexer_tx,
    )
    .await?;

    let id = server::modules::accounting::resolve_external_account_id(
        pool,
        &request.profile_name,
        &request.account,
    )
    .await?;
    load_test_account(pool, &request.profile_name, id, &request.account).await
}

async fn load_test_account(
    pool: &DatabaseContext,
    profile_name: &str,
    id: i64,
    account: &str,
) -> Result<TestAccount, tonic::Status> {
    let row = sqlx::query(
        "SELECT denomination_currency FROM ledger_accounts
         WHERE id = $1 AND schema_id = (SELECT id FROM schemas WHERE name = $2)",
    )
    .bind(id)
    .bind(profile_name)
    .fetch_one(pool)
    .await
    .map_err(|error| tonic::Status::internal(error.to_string()))?;
    Ok(TestAccount {
        id,
        account: account.to_string(),
        denomination_currency: row
            .try_get("denomination_currency")
            .map_err(|error| tonic::Status::internal(error.to_string()))?,
    })
}

/// Supplies explicit balance-sheet classifications and a result account for
/// lifecycle/carry-forward fixtures that do not exercise income accounting.
pub async fn close_balance_only_fixture(
    pool: &DatabaseContext,
    request: common::proto::kompress::accounting::CloseAccountingPeriodRequest,
    actor: uuid::Uuid,
) -> Result<common::proto::kompress::accounting::AccountingPeriod, tonic::Status> {
    use common::proto::kompress::table_definition::{AddTableColumnsRequest, ColumnDefinition};
    use common::proto::kompress::tables_data::PostTableDataRequest;
    use common::proto::kompress::common::{CellValue as Value, cell_value::Kind};
    let metadata: Option<(String, i64, String, String, String)> = sqlx::query_as(
        "SELECT profile.name, definition.id, definition.table_name, column_definition.physical_name, column_definition.display_name
         FROM periods period JOIN schemas profile ON profile.id = period.schema_id
         JOIN profile_account_definitions catalogue ON catalogue.schema_id = profile.id
         JOIN table_definitions definition ON definition.id = catalogue.table_definition_id
         JOIN table_definition_columns column_definition ON column_definition.id = catalogue.account_column_id
         WHERE period.id = $1 AND period.status = 'open'",
    ).bind(request.period_id).fetch_optional(pool).await.map_err(server::error::internal)?;
    if let Some((profile, table_id, table, _, account_alias)) = metadata {
        let quote = |value: &str| format!("\"{}\"", value.replace('"', "\"\""));
        let class: Option<(String, String)> = sqlx::query_as("SELECT physical_name, display_name FROM table_definition_columns WHERE table_definition_id = $1 AND LOWER(field_type) = 'account_statement_class'")
            .bind(table_id).fetch_optional(pool).await.map_err(server::error::internal)?;
        if class.is_none() {
            server::table_definition::add_table_columns(
                pool,
                AddTableColumnsRequest {
                    profile_name: profile.clone(),
                    table_name: table.clone(),
                    columns: vec![ColumnDefinition {
                        name: "Closing fixture class".into(),
                        field_type: "account_statement_class".into(),
                        ..Default::default()
                    }],
                    ..Default::default()
                },
            )
            .await?;
        }
        let (physical, alias): (String, String) = sqlx::query_as("SELECT physical_name, display_name FROM table_definition_columns WHERE table_definition_id = $1 AND LOWER(field_type) = 'account_statement_class'")
            .bind(table_id).fetch_one(pool).await.map_err(server::error::internal)?;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {}.{} SET {} = 'A' WHERE NOT deleted AND ({} IS NULL OR {} = '')",
            quote(&profile),
            quote(&table),
            quote(&physical),
            quote(&physical),
            quote(&physical)
        )))
        .execute(pool)
        .await
        .map_err(server::error::internal)?;
        let configured: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pl_rules WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) AND NOT deleted)")
            .bind(&profile)
            .fetch_one(pool).await.map_err(server::error::internal)?;
        if !configured {
            let text = |value: &str| Value {
                kind: Some(Kind::Text(value.into())),
            };
            let (indexer, _receiver) = tokio::sync::mpsc::channel(8);
            server::tables_data::post_table_data(
                pool,
                PostTableDataRequest {
                    profile_name: profile.clone(),
                    table_name: table,
                    data: value_writes([
                        (account_alias, text("999999")),
                        (alias, text("P")),
                    ]),
                },
                &indexer,
            )
            .await?;
            let result: i64 = sqlx::query_scalar("SELECT id FROM ledger_accounts WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) AND number = '999999'")
                .bind(&profile).fetch_one(pool).await.map_err(server::error::internal)?;
            server::tables_data::post_table_data(
                pool,
                PostTableDataRequest {
                    profile_name: profile,
                    table_name: "pl_rules".into(),
                    data: value_writes([("result_account".into(), link_cell(result))]),
                },
                &indexer,
            )
            .await?;
        }
    }
    server::modules::accounting::close_accounting_period(pool, request, actor).await
}

/// A money amount as a request carries it.
/// The official rate of the publication before the transaction date, named explicitly.
pub fn official_rate_options() -> common::proto::kompress::common::CurrencyConversionOptions {
    use common::proto::kompress::exchange_rates::{
        ExchangeRateDateRule, ExchangeRateSelection, ExchangeRateSource,
    };
    server::modules::exchange_rates::conversion_options(ExchangeRateSelection {
        date_rule: ExchangeRateDateRule::PreviousPublication as i32,
        source: ExchangeRateSource::Official as i32,
        specific_rate_date: None,
        custom_rate_record_id: None,
        custom_rate_revision: None,
        reason: String::new(),
        rate_source_id: None,
    })
    .unwrap()
}

pub fn money(amount: &str, currency: &str) -> Option<::common::proto::kompress::common::Money> {
    Some(::common::proto::kompress::common::Money {
        amount: amount.to_string(),
        currency: currency.to_string(),
    })
}

pub fn manual_cell(value: ::common::proto::kompress::common::CellValue) -> ::common::proto::kompress::common::CellWrite {
    ::common::proto::kompress::common::CellWrite::manual(value)
}

pub fn automatic_cell() -> ::common::proto::kompress::common::CellWrite {
    ::common::proto::kompress::common::CellWrite::automatic()
}

pub fn decimal_cell(value: impl ToString) -> ::common::proto::kompress::common::CellValue {
    ::common::proto::kompress::common::CellValue {
        kind: Some(::common::proto::kompress::common::cell_value::Kind::Decimal(value.to_string())),
    }
}

pub fn temporal_cell(value: impl ToString) -> ::common::proto::kompress::common::CellValue {
    ::common::proto::kompress::common::CellValue {
        kind: Some(::common::proto::kompress::common::cell_value::Kind::Temporal(value.to_string())),
    }
}

pub fn integer_cell(value: i64) -> ::common::proto::kompress::common::CellValue {
    ::common::proto::kompress::common::CellValue {
        kind: Some(::common::proto::kompress::common::cell_value::Kind::Integer(value)),
    }
}

pub fn link_cell(id: i64) -> ::common::proto::kompress::common::CellValue {
    ::common::proto::kompress::common::CellValue {
        kind: Some(::common::proto::kompress::common::cell_value::Kind::Link(
            ::common::proto::kompress::common::LinkValue { id },
        )),
    }
}

/// What a client reads from the import descriptor before it prepares rows.
pub async fn import_contract(
    pool: &DatabaseContext, profile: &str, table: &str,
) -> ::common::domain::ImportContractRef {
    let (table_id, revision): (i64, i64) = sqlx::query_as(
        "SELECT t.id, t.import_revision FROM table_definitions t JOIN schemas s ON s.id = t.schema_id
         WHERE s.name = $1 AND t.table_name = $2",
    ).bind(profile).bind(table).fetch_one(pool).await.expect("import contract must exist");
    ::common::domain::ImportContractRef {
        table_id: table_id.try_into().unwrap(), revision: revision.try_into().unwrap(),
    }
}

/// The deletion of a table exactly as its plan shows it now to somebody who may
/// delete profiles, or may not.
pub async fn reviewed_deletion(
    pool: &DatabaseContext, profile: &str, table: &str, allow_profile_deletion: bool,
) -> ::common::proto::kompress::table_definition::DeleteTableRequest {
    use ::common::domain::{Reviewed, TableId};
    let plan = server::table_definition::get_table_deletion_plan(
        pool,
        ::common::proto::kompress::table_definition::GetTableDeletionPlanRequest {
            profile_name: profile.to_string(), table_name: table.to_string(),
        },
        allow_profile_deletion,
    ).await.expect("deletion plan should load");
    Reviewed::<TableId>::try_from(&plan).unwrap().delete_request(profile.to_string(), table.to_string())
}

/// Takes over the values of `id` as they were reviewed at `reviewed_revision`.
pub fn accept_link(id: i64, reviewed_revision: i64) -> ::common::proto::kompress::common::CellWrite {
    use ::common::proto::kompress::common::{AcceptLink, CellWrite, cell_write::Operation};
    CellWrite { operation: Some(Operation::AcceptLink(AcceptLink { id, reviewed_revision })) }
}

pub fn money_cell(amount: &str, currency: &str) -> ::common::proto::kompress::common::CellValue {
    ::common::proto::kompress::common::CellValue {
        kind: Some(::common::proto::kompress::common::cell_value::Kind::Money(
            ::common::proto::kompress::common::Money {
                amount: amount.into(),
                currency: currency.into(),
            },
        )),
    }
}

/// A persisted quote for row-driven and direct conversion fixtures.
pub async fn saved_rate_fixture(pool: &DatabaseContext, profile: &str, date: &str, currency: &str, units: &str) -> i64 {
    use common::proto::kompress::common::{CellValue, cell_value::Kind};
    let decimal = |value: &str| CellValue { kind: Some(Kind::Decimal(value.into())) };
    let text = |value: &str| CellValue { kind: Some(Kind::Text(value.into())) };
    let (indexer, _receiver) = tokio::sync::mpsc::channel(8);
    server::tables_data::post_table_data(pool, common::proto::kompress::tables_data::PostTableDataRequest {
        profile_name: profile.into(), table_name: "custom_rates".into(),
        data: value_writes([
            ("rate_date".into(), temporal_cell(date)),
            ("accounting_currency".into(), text("EUR")), ("accounting_units".into(), decimal("1")),
            ("foreign_currency".into(), text(currency)), ("foreign_units".into(), decimal(units)),
        ]),
    }, &indexer).await.unwrap().inserted_id
}

pub async fn published_rate_fixture(pool: &DatabaseContext, date: &str, currency: &str, units_per_eur: &str) {
    use jiff_sqlx::ToSqlx;
    let payload_hash = "a".repeat(64);
    let date = date.parse::<jiff::civil::Date>().unwrap().to_sqlx();
    let batch: i64 = sqlx::query_scalar(
        "INSERT INTO rate_imports (source_id, requested_from, requested_through, endpoint)
         VALUES ('ecb', $1, $1, 'test') RETURNING id",
    )
    .bind(date)
    .fetch_one(pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO official_rates (
             source_id, rate_date, accounting_currency, accounting_units,
             foreign_currency, foreign_units, source_record_key,
             source_payload_hash, observation_hash, import_batch_id
         )
         VALUES ('ecb', $1, 'EUR', 1, $2, $3::NUMERIC, $1::TEXT || ':' || $2, $4, $5, $6)",
    )
    .bind(date)
    .bind(currency)
    .bind(units_per_eur)
    .bind(&payload_hash)
    .bind(format!("{batch:064x}"))
    .bind(batch)
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE rate_imports
         SET status = 'succeeded', completed_at = CURRENT_TIMESTAMP,
             verified_through_date = requested_through, source_payload_hash = $2,
             observation_count = 1, inserted_observation_count = 1
         WHERE id = $1",
    )
    .bind(batch)
    .bind(payload_hash)
    .execute(pool)
    .await
    .unwrap();
}
