use crate::analytics::catalog::AnalyticsTableMetadata;
use crate::db::DatabaseConfig;
use datafusion::catalog::memory::{MemoryCatalogProvider, MemorySchemaProvider};
use datafusion::catalog::{CatalogProvider, SchemaProvider};
use datafusion::execution::memory_pool::FairSpillPool;
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::catalog::TableProvider;
use datafusion::physical_plan::SendableRecordBatchStream;
use datafusion::prelude::{col, lit, SessionConfig, SessionContext};
use datafusion::sql::parser::{DFParser, Statement};
use datafusion::sql::sqlparser::ast::Statement as SqlStatement;
use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
use datafusion::sql::TableReference;
use datafusion_table_providers::postgres::PostgresTableFactory;
use datafusion_table_providers::sql::db_connection_pool::postgrespool::PostgresConnectionPool;
use datafusion_table_providers::util::secrets::to_secret_map;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tonic::Status;

const ANALYTICS_CATALOG: &str = "analytics";
const MEMORY_LIMIT_BYTES: usize = 256 * 1024 * 1024;
const SPILL_LIMIT_BYTES: u64 = 1024 * 1024 * 1024;
const QUERY_CONCURRENCY: usize = 4;
const QUERY_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_SQL_BYTES: usize = 64 * 1024;
pub const DEFAULT_MAX_ROWS: usize = 1_000;
pub const MAX_ROWS: usize = 10_000;

/// Shared DataFusion execution core.
///
/// This type is transport-independent except for its current `tonic::Status`
/// errors. A future in-process API should wrap one shared instance in the
/// application facade described in `docs/analytics_internal_api.md`, rather
/// than invoking the generated gRPC service internally.
#[derive(Clone)]
pub struct AnalyticsEngine {
    table_factory: Arc<PostgresTableFactory>,
    runtime: Arc<RuntimeEnv>,
    concurrency: Arc<Semaphore>,
}

/// An Arrow-native query result and the limits governing its consumption.
///
/// This is the result boundary future internal consumers should use directly.
/// Keep the value alive while consuming `stream`: dropping it releases the
/// query's semaphore permit.
pub struct PreparedAnalyticsQuery {
    pub columns: Vec<(String, String)>,
    pub stream: SendableRecordBatchStream,
    pub max_rows: usize,
    pub timeout: Duration,
    _permit: OwnedSemaphorePermit,
}

impl AnalyticsEngine {
    pub async fn new(config: &DatabaseConfig) -> Result<Self, Box<dyn std::error::Error>> {
        let params = to_secret_map(HashMap::from([
            ("host".to_string(), config.host.clone()),
            ("port".to_string(), config.port.to_string()),
            ("user".to_string(), config.username.clone()),
            ("pass".to_string(), config.password.clone()),
            ("db".to_string(), config.database_name.clone()),
            ("sslmode".to_string(), "disable".to_string()),
        ]));
        let connection_pool = Arc::new(PostgresConnectionPool::new(params).await?);
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(FairSpillPool::new(MEMORY_LIMIT_BYTES)))
            .with_temp_file_path(std::env::temp_dir().join("komp_ac-datafusion"))
            .with_max_temp_directory_size(SPILL_LIMIT_BYTES)
            .build_arc()?;

        Ok(Self {
            table_factory: Arc::new(PostgresTableFactory::new(connection_pool)),
            runtime,
            concurrency: Arc::new(Semaphore::new(QUERY_CONCURRENCY)),
        })
    }

    /// Prepares the validated, bounded Arrow stream used by the gRPC adapter.
    ///
    /// This is also the low-level primitive for a future internal facade. Do
    /// not expose `SessionContext` instead: doing so would let callers bypass
    /// the engine's read-only validation, row limit, timeout, and concurrency
    /// controls. The remaining prerequisite is replacing `tonic::Status` with
    /// a transport-neutral analytics error.
    pub async fn prepare_query(
        &self,
        profile_name: &str,
        tables: &[AnalyticsTableMetadata],
        sql: &str,
        requested_max_rows: u32,
    ) -> Result<PreparedAnalyticsQuery, Status> {
        validate_read_only_query(sql)?;
        let max_rows = normalize_max_rows(requested_max_rows)?;
        let permit = Arc::clone(&self.concurrency)
            .acquire_owned()
            .await
            .map_err(|_| Status::unavailable("Analytics execution is shutting down"))?;

        let context = tokio::time::timeout(
            QUERY_TIMEOUT,
            self.build_context(profile_name, tables),
        )
        .await
        .map_err(|_| Status::deadline_exceeded("Analytics catalog setup timed out"))??;

        let dataframe = tokio::time::timeout(QUERY_TIMEOUT, context.sql(sql))
            .await
            .map_err(|_| Status::deadline_exceeded("Analytics query planning timed out"))?
            .map_err(map_query_error)?;
        let columns = dataframe
            .schema()
            .fields()
            .iter()
            .map(|field| (field.name().clone(), field.data_type().to_string()))
            .collect();
        let dataframe = dataframe
            .limit(0, Some(max_rows.saturating_add(1)))
            .map_err(map_query_error)?;
        let stream = tokio::time::timeout(QUERY_TIMEOUT, dataframe.execute_stream())
            .await
            .map_err(|_| Status::deadline_exceeded("Analytics query startup timed out"))?
            .map_err(map_query_error)?;

        Ok(PreparedAnalyticsQuery {
            columns,
            stream,
            max_rows,
            timeout: QUERY_TIMEOUT,
            _permit: permit,
        })
    }

    async fn build_context(
        &self,
        profile_name: &str,
        tables: &[AnalyticsTableMetadata],
    ) -> Result<SessionContext, Status> {
        let target_partitions = std::thread::available_parallelism()
            .map(usize::from)
            .unwrap_or(1)
            .min(4);
        let config = SessionConfig::new()
            .with_create_default_catalog_and_schema(false)
            .with_default_catalog_and_schema(ANALYTICS_CATALOG, profile_name)
            .with_information_schema(false)
            .with_target_partitions(target_partitions)
            .with_batch_size(1_024)
            .set_str("datafusion.sql_parser.dialect", "PostgreSQL");
        let context = SessionContext::new_with_config_rt(config, Arc::clone(&self.runtime));
        let schema = Arc::new(MemorySchemaProvider::new());

        for table in tables {
            let provider = self
                .table_factory
                .table_provider(TableReference::partial(
                    profile_name.to_string(),
                    table.table_name.clone(),
                ))
                .await
                .map_err(|error| {
                    Status::failed_precondition(format!(
                        "Could not expose analytics table '{}': {}",
                        table.table_name, error
                    ))
                })?;
            let view = alias_view(&context, provider, table)?;
            schema
                .register_table(table.table_name.clone(), view)
                .map_err(map_catalog_error)?;
        }

        let catalog = MemoryCatalogProvider::new();
        catalog
            .register_schema(profile_name, schema)
            .map_err(map_catalog_error)?;
        context.register_catalog(ANALYTICS_CATALOG, Arc::new(catalog));
        Ok(context)
    }
}

fn alias_view(
    context: &SessionContext,
    provider: Arc<dyn TableProvider>,
    table: &AnalyticsTableMetadata,
) -> Result<Arc<dyn TableProvider>, Status> {
    let provider_schema = provider.schema();
    let provider_names = provider_schema
        .fields()
        .iter()
        .map(|field| field.name().as_str())
        .collect::<HashSet<_>>();
    let mut expressions = Vec::with_capacity(table.columns.len() + table.links.len() + 2);
    let mut public_names = HashSet::new();

    if provider_names.contains("id") {
        public_names.insert("id".to_string());
        expressions.push(col("id"));
    }
    for column in &table.columns {
        if !provider_names.contains(column.physical_name.as_str()) {
            return Err(Status::failed_precondition(format!(
                "Analytics metadata for '{}.{}' points to missing physical column '{}'",
                table.table_name, column.display_name, column.physical_name
            )));
        }
        ensure_unique_public_name(&mut public_names, &table.table_name, &column.display_name)?;
        expressions.push(col(&column.physical_name).alias(&column.display_name));
    }
    for link in &table.links {
        let foreign_key = format!("{}_id", link.linked_table);
        if provider_names.contains(foreign_key.as_str()) {
            ensure_unique_public_name(&mut public_names, &table.table_name, &foreign_key)?;
            expressions.push(col(&foreign_key));
        }
    }
    if provider_names.contains("created_at") {
        ensure_unique_public_name(&mut public_names, &table.table_name, "created_at")?;
        expressions.push(col("created_at"));
    }

    let mut dataframe = context.read_table(provider).map_err(map_catalog_error)?;
    if provider_names.contains("deleted") {
        dataframe = dataframe
            .filter(col("deleted").eq(lit(false)))
            .map_err(map_catalog_error)?;
    }
    dataframe
        .select(expressions)
        .map(|dataframe| dataframe.into_view())
        .map_err(map_catalog_error)
}

fn ensure_unique_public_name(
    public_names: &mut HashSet<String>,
    table_name: &str,
    column_name: &str,
) -> Result<(), Status> {
    if public_names.insert(column_name.to_string()) {
        Ok(())
    } else {
        Err(Status::failed_precondition(format!(
            "Analytics table '{}' exposes duplicate public column name '{}'",
            table_name, column_name
        )))
    }
}

fn validate_read_only_query(sql: &str) -> Result<(), Status> {
    if sql.trim().is_empty() {
        return Err(Status::invalid_argument("SQL query cannot be empty"));
    }
    if sql.len() > MAX_SQL_BYTES {
        return Err(Status::invalid_argument(format!(
            "SQL query exceeds the {} byte limit",
            MAX_SQL_BYTES
        )));
    }

    let dialect = PostgreSqlDialect {};
    let mut statements = DFParser::parse_sql_with_dialect(sql, &dialect)
        .map_err(|error| Status::invalid_argument(format!("Invalid SQL: {}", error)))?;
    if statements.len() != 1 {
        return Err(Status::invalid_argument(
            "Exactly one analytics query is required",
        ));
    }
    match statements.pop_front() {
        Some(Statement::Statement(statement))
            if matches!(statement.as_ref(), SqlStatement::Query(_)) =>
        {
            Ok(())
        }
        _ => Err(Status::permission_denied(
            "Analytics SQL is read-only; only SELECT queries are allowed",
        )),
    }
}

fn normalize_max_rows(requested: u32) -> Result<usize, Status> {
    if requested == 0 {
        return Ok(DEFAULT_MAX_ROWS);
    }
    let requested = requested as usize;
    if requested > MAX_ROWS {
        return Err(Status::invalid_argument(format!(
            "max_rows cannot exceed {}",
            MAX_ROWS
        )));
    }
    Ok(requested)
}

fn map_catalog_error(error: datafusion::error::DataFusionError) -> Status {
    Status::failed_precondition(format!("Analytics catalog error: {}", error))
}

fn map_query_error(error: datafusion::error::DataFusionError) -> Status {
    Status::invalid_argument(format!("Analytics query failed: {}", error))
}

#[cfg(test)]
mod tests {
    use super::{
        alias_view, normalize_max_rows, validate_read_only_query, DEFAULT_MAX_ROWS, MAX_ROWS,
    };
    use crate::analytics::catalog::{AnalyticsColumnMetadata, AnalyticsTableMetadata};
    use datafusion::arrow::array::{ArrayRef, BooleanArray, Int64Array};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::datasource::MemTable;
    use datafusion::prelude::SessionContext;
    use std::sync::Arc;

    #[test]
    fn accepts_selects_and_ctes() {
        assert!(validate_read_only_query("SELECT 1").is_ok());
        assert!(validate_read_only_query("WITH totals AS (SELECT 1 AS n) SELECT n FROM totals")
            .is_ok());
    }

    #[test]
    fn rejects_writes_and_multiple_statements() {
        assert!(validate_read_only_query("INSERT INTO invoices VALUES (1)").is_err());
        assert!(validate_read_only_query("SELECT 1; SELECT 2").is_err());
    }

    #[test]
    fn normalizes_and_limits_row_count() {
        assert_eq!(normalize_max_rows(0).unwrap(), DEFAULT_MAX_ROWS);
        assert_eq!(normalize_max_rows(MAX_ROWS as u32).unwrap(), MAX_ROWS);
        assert!(normalize_max_rows(MAX_ROWS as u32 + 1).is_err());
    }

    #[tokio::test]
    async fn view_exposes_aliases_and_hides_ordinals_and_deleted_rows() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("deleted", DataType::Boolean, false),
            Field::new("1", DataType::Int64, true),
        ]));
        let columns = vec![
            Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef,
            Arc::new(BooleanArray::from(vec![false, true])) as ArrayRef,
            Arc::new(Int64Array::from(vec![10, 90])) as ArrayRef,
        ];
        let batch = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
        let provider = Arc::new(MemTable::try_new(schema, vec![vec![batch]]).unwrap());
        let table = AnalyticsTableMetadata {
            id: 1,
            table_name: "invoices".to_string(),
            base_currency: None,
            columns: vec![AnalyticsColumnMetadata {
                physical_name: "1".to_string(),
                display_name: "invoice_total".to_string(),
                field_type: "Integer".to_string(),
                rounding: "none".to_string(),
            }],
            links: Vec::new(),
        };
        let context = SessionContext::new();
        let view = alias_view(&context, provider, &table).unwrap();
        context.register_table("invoices", view).unwrap();

        let result = context
            .sql("SELECT SUM(invoice_total) AS total FROM invoices")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let total = result[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0);
        assert_eq!(total, 10);
        assert!(context.sql("SELECT \"1\" FROM invoices").await.is_err());
    }
}
