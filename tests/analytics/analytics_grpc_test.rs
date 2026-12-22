#![cfg(feature = "datafusion")]

use crate::common::{load_display_to_physical_map, setup_isolated_db, test_profile_name};
use common::proto::kompress::analytics::analytics_service_client::AnalyticsServiceClient;
use common::proto::kompress::analytics::analytics_service_server::AnalyticsServiceServer;
use common::proto::kompress::analytics::analytics_value::Kind;
use common::proto::kompress::analytics::{
    AnalyticsResultBatch, ExecuteAnalyticsQueryRequest, GetAnalyticsCatalogRequest,
};
use common::proto::kompress::table_definition::{ColumnDefinition, PostTableDefinitionRequest};
use jiff::civil::date;
use jiff_sqlx::ToSqlx;
use rand::distr::Alphanumeric;
use rand::{RngExt, rng};
use rust_decimal::Decimal;
use server::analytics::{AnalyticsEngine, AnalyticsRuntime, AnalyticsServiceImpl};
use server::auth::rbac;
use server::auth::{jwt::Claims, middleware::AuthenticatedUser};
use server::db::DatabaseConfig;
use server::db::DatabaseContext;
use server::table_definition::post_table_definition;
use std::str::FromStr;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tonic::metadata::MetadataValue;
use tonic::service::Interceptor;
use tonic::transport::server::TcpIncoming;
use tonic::transport::{Channel, Server};
use tonic::{Code, Request, Status};
use url::Url;
use uuid::Uuid;

const VALID_TOKEN: &str = "analytics-integration-reader";
const DENIED_TOKEN: &str = "analytics-integration-denied";

#[derive(Clone, Copy)]
struct TestAuthInterceptor;

impl Interceptor for TestAuthInterceptor {
    fn call(&mut self, mut request: Request<()>) -> Result<Request<()>, Status> {
        let token = request
            .metadata()
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.strip_prefix("Bearer "))
            .ok_or_else(|| Status::unauthenticated("Missing authorization header"))?;
        // Analytics has no permission of its own: it shows exactly what its
        // caller could read row by row. superadmin reads every table; guest
        // holds nothing until an admin grants it something.
        let role = match token {
            VALID_TOKEN => "superadmin",
            DENIED_TOKEN => "guest",
            _ => return Err(Status::unauthenticated("Invalid integration-test token")),
        };
        request.extensions_mut().insert(Claims {
            sub: Uuid::nil(),
            exp: i64::MAX,
            iat: 0,
            epoch: 0,
        });
        request.extensions_mut().insert(AuthenticatedUser {
            id: Uuid::nil(),
            role: role.to_string(),
        });
        Ok(request)
    }
}

struct AnalyticsHarness {
    client: AnalyticsServiceClient<Channel>,
    runtime: AnalyticsRuntime,
    pool: DatabaseContext,
    profile_name: String,
    table_name: String,
    shutdown: Option<oneshot::Sender<()>>,
    server_task: JoinHandle<()>,
}

impl AnalyticsHarness {
    async fn start() -> Self {
        dotenvy::from_filename(".env_test").ok();
        let pool = setup_isolated_db().await;
        let profile_name = test_profile_name(&pool).await;
        let table_name = unique_table_name();
        create_runtime_table(&pool, &profile_name, &table_name).await;
        insert_runtime_rows(&pool, &profile_name, &table_name).await;

        let database_name = sqlx::query_scalar::<_, String>("SELECT current_database()")
            .fetch_one(&pool)
            .await
            .expect("The isolated analytics database must report its name");
        let config = test_database_config(database_name);
        let engine = AnalyticsEngine::new(&config, &pool)
            .await
            .expect("DataFusion PostgreSQL provider must connect to the test database");
        let runtime = AnalyticsRuntime::new(pool.pool().clone(), engine);
        let service = AnalyticsServiceImpl::new(runtime.clone());
        let incoming = TcpIncoming::bind("127.0.0.1:0".parse().unwrap())
            .expect("Analytics integration server must bind a test port");
        let address = incoming
            .local_addr()
            .expect("Analytics integration server must expose its local address");
        let (shutdown, shutdown_rx) = oneshot::channel();

        let server_task = tokio::spawn(async move {
            Server::builder()
                .add_service(AnalyticsServiceServer::with_interceptor(
                    service,
                    TestAuthInterceptor,
                ))
                .serve_with_incoming_shutdown(incoming, async {
                    let _ = shutdown_rx.await;
                })
                .await
                .expect("Analytics integration server failed");
        });

        let client = AnalyticsServiceClient::connect(format!("http://{}", address))
            .await
            .expect("Analytics gRPC client must connect to the test server");

        Self {
            client,
            runtime,
            pool,
            profile_name,
            table_name,
            shutdown: Some(shutdown),
            server_task,
        }
    }

    fn authorized<T>(&self, message: T) -> Request<T> {
        request_with_token(message, VALID_TOKEN)
    }

    async fn query(
        &mut self,
        sql: impl Into<String>,
        max_rows: u32,
    ) -> Result<Vec<AnalyticsResultBatch>, Status> {
        let request = self.authorized(ExecuteAnalyticsQueryRequest {
            profile_name: self.profile_name.clone(),
            sql: sql.into(),
            max_rows,
        });
        let mut stream = self
            .client
            .execute_analytics_query(request)
            .await?
            .into_inner();
        let mut batches = Vec::new();
        while let Some(batch) = stream.message().await? {
            batches.push(batch);
        }
        Ok(batches)
    }

    async fn stop(mut self) {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
        self.server_task
            .await
            .expect("Analytics integration server task failed");
        let drop_sql = format!(
            "DROP TABLE IF EXISTS \"{}\".\"{}\"",
            self.profile_name, self.table_name
        );
        sqlx::query(sqlx::AssertSqlSafe(drop_sql))
            .execute(&self.pool)
            .await
            .expect("Analytics integration table cleanup failed");
    }
}

#[tokio::test]
#[parallel(db)]
async fn analytics_rejects_unsettled_values_in_aggregates_and_filters_but_allows_counting_rows() {
    let mut harness = AnalyticsHarness::start().await;
    let _ = rbac::init_rbac(&harness.pool).await;
    let table = harness.table_name.clone();
    let profile = &harness.profile_name;
    let row_id = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        r#"SELECT id FROM "{profile}"."{table}" WHERE NOT deleted ORDER BY id LIMIT 1"#,
    ))).fetch_one(&harness.pool).await.unwrap();
    let affected = sqlx::query(
        "INSERT INTO table_row_waiting
             (table_definition_id, row_id, target_column, reason, source_table, source_id, source_column)
         SELECT t.id, $3, c.physical_name, 'Missing rate', t.table_name, $3, c.physical_name
         FROM active_table_definitions t JOIN schemas s ON t.schema_id = s.id
         JOIN table_definition_columns c ON c.table_definition_id = t.id
         WHERE s.name = $1 AND t.table_name = $2 AND c.display_name = 'invoice_total'",
    ).bind(profile).bind(&table).bind(row_id).execute(&harness.pool).await.unwrap();
    assert_eq!(affected.rows_affected(), 1);
    // The provider checks again on the scan connection if the status
    // changed after the Rust preflight. It must fail instead of filtering
    // these rows out and sending an apparently successful empty result.
    let scan = sqlx::query_scalar::<_, i32>(
        "SELECT 1 FROM active_table_definitions t
         JOIN schemas s ON t.schema_id = s.id
         JOIN table_definition_columns c ON c.table_definition_id = t.id
         WHERE s.name = $1 AND t.table_name = $2 AND c.display_name = 'invoice_total'
           AND public.require_report_values(t.id, jsonb_build_array(c.physical_name)::TEXT)",
    ).bind(profile).bind(&table).fetch_all(&harness.pool).await.unwrap_err();
    assert!(scan.to_string().contains("invoice_total"), "{scan}");
    for sql in [
        format!(r#"SELECT SUM(invoice_total) FROM "{table}""#),
        format!(r#"SELECT customer FROM "{table}" WHERE invoice_total IS NOT NULL"#),
    ] {
        let error = harness.query(sql, 10).await.unwrap_err();
        assert!(error.message().contains("invoice_total"), "{error}");
        assert!(error.message().contains(&format!("#{row_id}")), "{error}");
    }
    // The report does not include the waiting record, so it is complete.
    let total = harness.query(
        format!(r#"SELECT SUM(invoice_total) FROM "{table}" WHERE id <> {row_id}"#), 10,
    ).await.unwrap();
    assert_eq!(total.iter().map(|batch| batch.rows.len()).sum::<usize>(), 1);
    let count = harness.query(format!(r#"SELECT COUNT(*) FROM "{table}""#), 10).await.unwrap();
    let row = count.iter().flat_map(|batch| &batch.rows).next().unwrap();
    assert_eq!(int64_value(&row.values[0]), 3);
    harness.query(format!(r#"SELECT customer FROM "{table}""#), 10).await.unwrap();
    harness.stop().await;
}

#[tokio::test]
#[parallel(db)]
async fn analytics_grpc_catalog_query_streaming_and_guards_work_end_to_end() {
    let mut harness = AnalyticsHarness::start().await;
    let _ = rbac::init_rbac(&harness.pool).await;

    let missing_auth = harness
        .client
        .get_analytics_catalog(GetAnalyticsCatalogRequest {
            profile_name: harness.profile_name.clone(),
        })
        .await
        .expect_err("Analytics catalog must require authentication");
    assert_eq!(missing_auth.code(), Code::Unauthenticated);

    // A role that may read nothing is told so plainly, on both calls: analytics
    // never hides a refusal behind an empty result.
    let denied_catalog = harness
        .client
        .get_analytics_catalog(request_with_token(
            GetAnalyticsCatalogRequest {
                profile_name: harness.profile_name.clone(),
            },
            DENIED_TOKEN,
        ))
        .await
        .expect_err("A role without read grants must be refused the catalog");
    assert_eq!(denied_catalog.code(), Code::PermissionDenied);

    let denied_query = harness
        .client
        .execute_analytics_query(request_with_token(
            ExecuteAnalyticsQueryRequest {
                profile_name: harness.profile_name.clone(),
                sql: format!("SELECT * FROM {}", harness.table_name),
                max_rows: 10,
            },
            DENIED_TOKEN,
        ))
        .await
        .expect_err("A role without read grants must not run analytics queries");
    assert_eq!(denied_query.code(), Code::PermissionDenied);

    let catalog_request = harness.authorized(GetAnalyticsCatalogRequest {
        profile_name: harness.profile_name.clone(),
    });
    let catalog = harness
        .client
        .get_analytics_catalog(catalog_request)
        .await
        .expect("Analytics catalog request must succeed")
        .into_inner();
    let table = catalog
        .tables
        .iter()
        .find(|table| table.name == harness.table_name)
        .expect("The runtime table must appear in the analytics catalog");
    let visible_columns = table
        .columns
        .iter()
        .map(|column| column.name.as_str())
        .collect::<Vec<_>>();
    assert!(visible_columns.contains(&"id"));
    assert!(visible_columns.contains(&"customer"));
    assert!(visible_columns.contains(&"invoice_total"));
    assert!(visible_columns.contains(&"issued_on"));
    assert!(visible_columns.contains(&"created_at"));
    assert!(!visible_columns.contains(&"deleted"));
    assert!(!visible_columns.iter().any(|column| {
        !column.is_empty() && column.chars().all(|character| character.is_ascii_digit())
    }));

    let internal_catalog = harness
        .runtime
        .catalog(&harness.profile_name)
        .await
        .expect("The internal API must expose the analytics catalog");
    assert!(
        internal_catalog
            .iter()
            .any(|table| table.table_name == harness.table_name)
    );

    let internal_sql = format!("SELECT id FROM \"{}\" ORDER BY id", harness.table_name);
    let mut internal_query = harness
        .runtime
        .execute(&harness.profile_name, &internal_sql, 1)
        .await
        .expect("The internal API must prepare an Arrow query stream");
    assert_eq!(internal_query.columns()[0].name, "id");
    let mut internal_rows = 0;
    while let Some(batch) = internal_query
        .next_batch()
        .await
        .expect("The internal Arrow query must execute")
    {
        internal_rows += batch.num_rows();
    }
    assert_eq!(internal_rows, 1);
    assert!(internal_query.truncated());
    drop(internal_query);

    let aggregate_sql = format!(
        "SELECT customer, COUNT(*) AS invoice_count, SUM(invoice_total) AS total \
         FROM \"{}\" GROUP BY customer ORDER BY customer",
        harness.table_name
    );
    let batches = harness
        .query(aggregate_sql, 100)
        .await
        .expect("A real PostgreSQL aggregation through DataFusion must succeed");
    let data_batch = batches
        .iter()
        .find(|batch| !batch.rows.is_empty())
        .expect("The aggregation must return a data batch");
    assert_eq!(
        data_batch
            .columns
            .iter()
            .map(|column| column.name.as_str())
            .collect::<Vec<_>>(),
        vec!["customer", "invoice_count", "total"]
    );
    assert_eq!(data_batch.rows.len(), 2);
    assert_eq!(string_value(&data_batch.rows[0].values[0]), "acme");
    assert_eq!(int64_value(&data_batch.rows[0].values[1]), 2);
    assert_eq!(
        decimal_value(&data_batch.rows[0].values[2]),
        Decimal::new(3100, 2)
    );
    assert_eq!(string_value(&data_batch.rows[1].values[0]), "beta");
    assert_eq!(int64_value(&data_batch.rows[1].values[1]), 1);
    assert_eq!(
        decimal_value(&data_batch.rows[1].values[2]),
        Decimal::new(550, 2)
    );
    let final_batch = batches.last().expect("The query must send a final batch");
    assert!(final_batch.is_final);
    assert!(!final_batch.truncated);
    assert_eq!(final_batch.row_count, 2);

    let truncated_sql = format!("SELECT id FROM \"{}\" ORDER BY id", harness.table_name);
    let truncated = harness
        .query(truncated_sql, 1)
        .await
        .expect("A row-limited query must succeed");
    let truncated_final = truncated
        .last()
        .expect("A row-limited query must send a final batch");
    assert!(truncated_final.is_final);
    assert!(truncated_final.truncated);
    assert_eq!(truncated_final.row_count, 1);

    let physical_column_sql = format!("SELECT \"1\" FROM \"{}\"", harness.table_name);
    let physical_column = harness
        .query(physical_column_sql, 10)
        .await
        .expect_err("A physical ordinal must not be queryable");
    assert_eq!(physical_column.code(), Code::InvalidArgument);

    let too_many_rows_sql = format!("SELECT * FROM \"{}\"", harness.table_name);
    let too_many_rows = harness
        .query(too_many_rows_sql, 10_001)
        .await
        .expect_err("max_rows above the server maximum must fail");
    assert_eq!(too_many_rows.code(), Code::InvalidArgument);

    for sql in [
        "CREATE TABLE analytics_write_probe (id BIGINT)",
        "INSERT INTO analytics_write_probe VALUES (1)",
        "UPDATE analytics_write_probe SET id = 2",
        "DELETE FROM analytics_write_probe",
        "DROP TABLE analytics_write_probe",
        "COPY analytics_write_probe TO '/tmp/analytics-write-probe'",
    ] {
        let error = harness
            .query(sql, 10)
            .await
            .expect_err("DDL and DML must be rejected before catalog resolution");
        assert_eq!(error.code(), Code::PermissionDenied, "SQL was: {sql}");
    }

    let multiple = harness
        .query("SELECT 1; SELECT 2", 10)
        .await
        .expect_err("Multiple statements must be rejected");
    assert_eq!(multiple.code(), Code::InvalidArgument);

    let missing_profile_request = harness.authorized(GetAnalyticsCatalogRequest {
        profile_name: "analytics_profile_that_does_not_exist".to_string(),
    });
    let missing_profile = harness
        .client
        .get_analytics_catalog(missing_profile_request)
        .await
        .expect_err("An unknown profile must fail");
    assert_eq!(missing_profile.code(), Code::NotFound);

    harness.stop().await;
}

#[tokio::test]
#[parallel(db)]
async fn analytics_grpc_preserves_money_currency_and_rejects_mixed_union() {
    let mut harness = AnalyticsHarness::start().await;
    let _ = rbac::init_rbac(&harness.pool).await;
    let table_name = unique_table_name();
    create_money_table(&harness.pool, &harness.profile_name, &table_name).await;

    let batches = harness
        .query(format!("SELECT amount FROM \"{}\" ORDER BY amount", table_name), 10)
        .await
        .expect("A money column query must succeed");
    let rows = batches.iter().flat_map(|batch| &batch.rows).collect::<Vec<_>>();
    assert_eq!(rows.len(), 3);
    for (row, expected) in rows.iter().zip(["0.505", "10.50", "20.75"]) {
        match row.values[0].kind.as_ref() {
            Some(Kind::MoneyValue(value)) => {
                assert_eq!(value.amount, expected);
                assert_eq!(value.currency, "EUR");
            }
            other => panic!("Expected an analytics money value, got {other:?}"),
        }
    }
    let data_batch = batches
        .iter()
        .find(|batch| !batch.rows.is_empty())
        .expect("The money query must return a data batch");
    assert_eq!(data_batch.columns[0].currency.as_deref(), Some("EUR"));

    let batches = harness
        .query(format!("SELECT SUM(amount) FROM \"{}\"", table_name), 10)
        .await
        .expect("A money sum must succeed");
    let rows = batches.iter().flat_map(|batch| &batch.rows).collect::<Vec<_>>();
    assert_eq!(rows.len(), 1);
    match rows[0].values[0].kind.as_ref() {
        Some(Kind::MoneyValue(value)) => {
            assert_eq!(value.amount, "31.755");
            assert_eq!(value.currency, "EUR");
        }
        other => panic!("Expected an analytics money sum, got {other:?}"),
    }

    let batches = harness
        .query(format!("SELECT AVG(amount) FROM \"{}\"", table_name), 10)
        .await
        .expect("A money average must succeed as a plain number");
    let data_batch = batches
        .iter()
        .find(|batch| !batch.rows.is_empty())
        .expect("The average must return a data batch");
    assert!(matches!(data_batch.rows[0].values[0].kind.as_ref(), Some(Kind::StringValue(_))));
    assert_eq!(data_batch.columns[0].currency, None);

    let error = harness
        .query(
            format!(
                "SELECT amount FROM \"{}\" UNION ALL SELECT invoice_total FROM \"{}\"",
                table_name, harness.table_name
            ),
            10,
        )
        .await
        .expect_err("A union of money and plain numbers must fail");
    assert_eq!(error.code(), Code::InvalidArgument);

    let drop_sql = format!("DROP TABLE \"{}\".\"{}\"", harness.profile_name, table_name);
    sqlx::query(sqlx::AssertSqlSafe(drop_sql))
        .execute(&harness.pool)
        .await
        .expect("Analytics money table cleanup failed");
    harness.stop().await;
}

#[tokio::test]
#[parallel(db)]
async fn select_into_is_rejected_as_non_read_only_sql() {
    let mut harness = AnalyticsHarness::start().await;
    let _ = rbac::init_rbac(&harness.pool).await;
    let error = harness
        .query("SELECT 1 AS value INTO analytics_select_into_probe", 10)
        .await
        .expect_err("SELECT INTO must not be accepted by a read-only SQL endpoint");
    assert_eq!(error.code(), Code::PermissionDenied);
    harness.stop().await;
}

fn request_with_token<T>(message: T, token: &'static str) -> Request<T> {
    let mut request = Request::new(message);
    request.metadata_mut().insert(
        "authorization",
        MetadataValue::try_from(format!("Bearer {token}"))
            .expect("Integration-test token must be valid gRPC metadata"),
    );
    request
}

fn unique_table_name() -> String {
    let suffix = rng()
        .sample_iter(&Alphanumeric)
        .take(12)
        .map(char::from)
        .collect::<String>()
        .to_lowercase();
    format!("analytics_{suffix}")
}

async fn create_runtime_table(pool: &DatabaseContext, profile_name: &str, table_name: &str) {
    post_table_definition(
        pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            foreign_currencies: Vec::new(),
            generated_aliases: Vec::new(),
            global: false,
            accounting_currency: String::new(),
            table_name: table_name.to_string(),
            columns: vec![
                column("customer", "text"),
                column("invoice_total", "numeric"),
                column("issued_on", "date"),
            ],
            indexes: Vec::new(),
            profile_name: profile_name.to_string(),
            row_display_columns: Vec::new(),
        },
    )
    .await
    .expect("The analytics runtime table must be created");
}

async fn create_money_table(pool: &DatabaseContext, profile_name: &str, table_name: &str) {
    let mut amount = column("amount", "money");
    amount.currency = "EUR".to_string();
    post_table_definition(
        pool,
        PostTableDefinitionRequest {
            profile_name: profile_name.to_string(),
            table_name: table_name.to_string(),
            accounting_currency: "EUR".to_string(),
            columns: vec![amount],
            ..Default::default()
        },
    )
    .await
    .expect("The analytics money table must be created");

    let mappings = load_display_to_physical_map(pool, profile_name, table_name).await;
    let amount = mappings.get("amount").expect("amount must have a physical mapping");
    let insert_sql = format!(
        "INSERT INTO \"{}\".\"{}\" (\"{}\", deleted) VALUES ($1, false)",
        profile_name, table_name, amount
    );
    for amount in [Decimal::new(105, 1), Decimal::new(2075, 2), Decimal::new(505, 3)] {
        sqlx::query(sqlx::AssertSqlSafe(insert_sql.clone()))
            .bind(amount)
            .execute(pool)
            .await
            .expect("Analytics money row insert failed");
    }
}

fn column(name: &str, field_type: &str) -> ColumnDefinition {
    ColumnDefinition {
        link_mode: 0,
        linked_value: None,
        row_currency: None,
        conversion: None,
        exchange_rate: None,
        ledger_postings: Vec::new(),
        child_reference: None,
        accounting: None,
        required: false,
        unique: false,
        quantity_ledger: false,
        boolean_ledger: 0,
        name: name.to_string(),
        field_type: field_type.to_string(),
        rounding: 0,
        currency: String::new(),
    }
}

async fn insert_runtime_rows(pool: &DatabaseContext, profile_name: &str, table_name: &str) {
    let mappings = load_display_to_physical_map(pool, profile_name, table_name).await;
    let customer = mappings
        .get("customer")
        .expect("customer must have a physical mapping");
    let invoice_total = mappings
        .get("invoice_total")
        .expect("invoice_total must have a physical mapping");
    let issued_on = mappings
        .get("issued_on")
        .expect("issued_on must have a physical mapping");
    let insert_sql = format!(
        "INSERT INTO \"{}\".\"{}\" (\"{}\", \"{}\", \"{}\", deleted) \
         VALUES ($1, $2, $3, $4)",
        profile_name, table_name, customer, invoice_total, issued_on
    );
    let rows = [
        ("acme", Decimal::new(1025, 2), date(2026, 1, 1), false),
        ("acme", Decimal::new(2075, 2), date(2026, 1, 2), false),
        ("beta", Decimal::new(550, 2), date(2026, 1, 3), false),
        ("acme", Decimal::new(999_999, 2), date(2026, 1, 4), true),
    ];

    for (customer, total, issued_on, deleted) in rows {
        sqlx::query(sqlx::AssertSqlSafe(insert_sql.clone()))
            .bind(customer)
            .bind(total)
            .bind(issued_on.to_sqlx())
            .bind(deleted)
            .execute(pool)
            .await
            .expect("Analytics integration row insert failed");
    }
}

fn test_database_config(database_name: String) -> DatabaseConfig {
    let database_url = std::env::var("TEST_DATABASE_URL")
        .expect("TEST_DATABASE_URL must be set for analytics integration tests");
    let url = Url::parse(&database_url).expect("TEST_DATABASE_URL must be a valid PostgreSQL URL");
    DatabaseConfig {
        username: url.username().to_string(),
        password: url.password().unwrap_or_default().to_string(),
        host: url
            .host_str()
            .expect("TEST_DATABASE_URL must contain a host")
            .to_string(),
        port: url.port().unwrap_or(5432),
        database_name,
        max_connections: 5,
    }
}

fn string_value(value: &common::proto::kompress::analytics::AnalyticsValue) -> &str {
    match value.kind.as_ref() {
        Some(Kind::StringValue(value)) => value,
        other => panic!("Expected an analytics string value, got {other:?}"),
    }
}

fn int64_value(value: &common::proto::kompress::analytics::AnalyticsValue) -> i64 {
    match value.kind.as_ref() {
        Some(Kind::Int64Value(value)) => *value,
        other => panic!("Expected an analytics int64 value, got {other:?}"),
    }
}

fn decimal_value(value: &common::proto::kompress::analytics::AnalyticsValue) -> Decimal {
    Decimal::from_str(string_value(value)).expect("Analytics decimal string must parse exactly")
}
