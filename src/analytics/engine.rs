use crate::analytics::catalog::AnalyticsTableMetadata;
use crate::analytics::error::AnalyticsError;
use crate::db::DatabaseConfig;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::TableProvider;
use datafusion::catalog::memory::{MemoryCatalogProvider, MemorySchemaProvider};
use datafusion::catalog::{CatalogProvider, SchemaProvider};
use datafusion::execution::memory_pool::FairSpillPool;
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::physical_plan::SendableRecordBatchStream;
use datafusion::prelude::{SessionConfig, SessionContext, col, lit, when};
use datafusion::sql::TableReference;
use datafusion::sql::parser::{DFParser, Statement};
use datafusion::sql::sqlparser::ast::{Query, Select, Statement as SqlStatement, Visit, Visitor};
use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
use datafusion_table_providers::postgres::PostgresTableFactory;
use datafusion_table_providers::sql::db_connection_pool::postgrespool::PostgresConnectionPool;
use datafusion_table_providers::util::secrets::to_secret_map;
use futures::StreamExt;
use rusty_money::iso;
use std::collections::{HashMap, HashSet};
use std::ops::ControlFlow;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;

const ANALYTICS_CATALOG: &str = "analytics";
const MEMORY_LIMIT_BYTES: usize = 256 * 1024 * 1024;
const SPILL_LIMIT_BYTES: u64 = 1024 * 1024 * 1024;
const QUERY_CONCURRENCY: usize = 4;
const QUERY_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_SQL_BYTES: usize = 64 * 1024;
pub const DEFAULT_MAX_ROWS: usize = 1_000;
pub const MAX_ROWS: usize = 10_000;

#[derive(Clone, Debug)]
pub struct ViewDateFilter {
    pub table: String,
    pub column: String,
    pub start: i32,
    pub end: i32,
}

/// Shared DataFusion execution core.
///
/// Applications normally access this through `AnalyticsRuntime`, which loads
/// profile metadata before delegating to the engine.
#[derive(Clone)]
pub struct AnalyticsEngine {
    table_factory: Arc<PostgresTableFactory>,
    db_pool: sqlx::PgPool,
    runtime: Arc<RuntimeEnv>,
    concurrency: Arc<Semaphore>,
}

/// One result column: its name, its Arrow data type, and the currency of its
/// values when they are money.
#[derive(Clone, Debug)]
pub struct ResultColumn {
    pub name: String,
    pub data_type: String,
    pub currency: Option<&'static iso::Currency>,
}

/// A bounded, timeout-aware Arrow query result.
///
/// Call [`Self::next_batch`] to consume record batches. The query yields at
/// most [`Self::max_rows`] rows, reports whether additional rows were omitted
/// through [`Self::truncated`], and holds a shared concurrency permit until it
/// is exhausted or dropped.
pub struct PreparedAnalyticsQuery {
    columns: Vec<ResultColumn>,
    stream: SendableRecordBatchStream,
    max_rows: usize,
    row_count: usize,
    truncated: bool,
    finished: bool,
    deadline: Instant,
    _permit: OwnedSemaphorePermit,
}

impl PreparedAnalyticsQuery {
    /// Asynchronously returns the next bounded Arrow record batch.
    ///
    /// The execution deadline covers the full lifetime of the returned query,
    /// not each batch independently. `Ok(None)` means execution is complete.
    pub async fn next_batch(&mut self) -> Result<Option<RecordBatch>, AnalyticsError> {
        if self.finished {
            return Ok(None);
        }

        let batch = match tokio::time::timeout_at(self.deadline, self.stream.next()).await {
            Err(_) => {
                self.finished = true;
                return Err(AnalyticsError::DeadlineExceeded(
                    "Analytics query execution timed out".to_string(),
                ));
            }
            Ok(Some(Err(error))) => {
                self.finished = true;
                return Err(AnalyticsError::Internal(format!(
                    "Analytics execution failed: {}",
                    error
                )));
            }
            Ok(Some(Ok(batch))) => batch,
            Ok(None) => {
                self.finished = true;
                return Ok(None);
            }
        };

        let available = self.max_rows.saturating_sub(self.row_count);
        if batch.num_rows() > available {
            self.truncated = true;
            self.finished = true;
            if available == 0 {
                return Ok(None);
            }
            self.row_count += available;
            return Ok(Some(batch.slice(0, available)));
        }

        self.row_count += batch.num_rows();
        Ok(Some(batch))
    }

    /// Names, Arrow data types and currencies produced by the query.
    pub fn columns(&self) -> &[ResultColumn] {
        &self.columns
    }

    pub fn schema(&self) -> datafusion::arrow::datatypes::SchemaRef {
        self.stream.schema()
    }

    /// Maximum number of rows this stream will return.
    pub fn max_rows(&self) -> usize {
        self.max_rows
    }

    /// Number of rows yielded so far.
    pub fn row_count(&self) -> usize {
        self.row_count
    }

    /// Whether at least one additional result row was omitted by the row cap.
    ///
    /// This is definitive after the stream returns `None`.
    pub fn truncated(&self) -> bool {
        self.truncated
    }
}

impl AnalyticsEngine {
    pub async fn new(config: &DatabaseConfig, db_pool: &sqlx::PgPool) -> Result<Self, Box<dyn std::error::Error>> {
        let params = to_secret_map(HashMap::from([
            ("host".to_string(), config.host.clone()),
            ("port".to_string(), config.port.to_string()),
            ("user".to_string(), config.username.clone()),
            ("pass".to_string(), config.password.clone()),
            ("db".to_string(), config.database_name.clone()),
            ("sslmode".to_string(), "disable".to_string()),
        ]));
        let connection_pool = Arc::new(
            PostgresConnectionPool::new(params)
                .await?
                .with_unsupported_type_action(
                    datafusion_table_providers::UnsupportedTypeAction::String,
                ),
        );
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(FairSpillPool::new(MEMORY_LIMIT_BYTES)))
            .with_temp_file_path(std::env::temp_dir().join("kompress-datafusion"))
            .with_max_temp_directory_size(SPILL_LIMIT_BYTES)
            .build_arc()?;

        Ok(Self {
            table_factory: Arc::new(PostgresTableFactory::new(connection_pool)),
            db_pool: db_pool.clone(),
            runtime,
            concurrency: Arc::new(Semaphore::new(QUERY_CONCURRENCY)),
        })
    }

    /// Prepares the validated, bounded Arrow query used by all adapters.
    pub async fn prepare_query(
        &self,
        profile_name: &str,
        tables: &[AnalyticsTableMetadata],
        sql: &str,
        requested_max_rows: u32,
    ) -> Result<PreparedAnalyticsQuery, AnalyticsError> {
        self.prepare_query_with_parameters(
            profile_name,
            tables,
            sql,
            requested_max_rows,
            HashMap::new(),
        )
        .await
    }

    pub async fn prepare_query_with_parameters(
        &self,
        profile_name: &str,
        tables: &[AnalyticsTableMetadata],
        sql: &str,
        requested_max_rows: u32,
        parameters: HashMap<String, datafusion::scalar::ScalarValue>,
    ) -> Result<PreparedAnalyticsQuery, AnalyticsError> {
        self.prepare_query_with_date_filter(
            profile_name,
            tables,
            sql,
            requested_max_rows,
            parameters,
            None,
        )
        .await
    }

    pub async fn prepare_query_with_date_filter(
        &self,
        profile_name: &str,
        tables: &[AnalyticsTableMetadata],
        sql: &str,
        requested_max_rows: u32,
        parameters: HashMap<String, datafusion::scalar::ScalarValue>,
        date_filter: Option<&ViewDateFilter>,
    ) -> Result<PreparedAnalyticsQuery, AnalyticsError> {
        validate_read_only_query(sql)?;
        let max_rows = normalize_max_rows(requested_max_rows)?;
        let permit = Arc::clone(&self.concurrency)
            .acquire_owned()
            .await
            .map_err(|_| {
                AnalyticsError::Unavailable("Analytics execution is shutting down".to_string())
            })?;

        let context = tokio::time::timeout(
            QUERY_TIMEOUT,
            self.build_context(profile_name, tables, date_filter),
        )
        .await
        .map_err(|_| {
            AnalyticsError::DeadlineExceeded("Analytics catalog setup timed out".to_string())
        })??;

        let dataframe = tokio::time::timeout(QUERY_TIMEOUT, context.sql(sql))
            .await
            .map_err(|_| {
                AnalyticsError::DeadlineExceeded("Analytics query planning timed out".to_string())
            })?
            .map_err(map_query_error)?;
        let dataframe = dataframe
            .with_param_values(parameters)
            .map_err(map_query_error)?;
        super::money::reject_mixed_currency_unions(dataframe.logical_plan())?;
        let columns = dataframe
            .schema()
            .fields()
            .iter()
            .map(|field| {
                Ok(ResultColumn {
                    name: field.name().clone(),
                    data_type: field.data_type().to_string(),
                    currency: super::money::result_currency(field)?,
                })
            })
            .collect::<Result<Vec<_>, AnalyticsError>>()?;
        let dataframe = dataframe
            .limit(0, Some(max_rows.saturating_add(1)))
            .map_err(map_query_error)?;
        let stream = tokio::time::timeout(QUERY_TIMEOUT, dataframe.execute_stream())
            .await
            .map_err(|_| {
                AnalyticsError::DeadlineExceeded("Analytics query startup timed out".to_string())
            })?
            .map_err(map_query_error)?;

        Ok(PreparedAnalyticsQuery {
            columns,
            stream,
            max_rows,
            row_count: 0,
            truncated: false,
            finished: false,
            deadline: Instant::now() + QUERY_TIMEOUT,
            _permit: permit,
        })
    }

    /// Plan against the authorized catalog without starting a physical query or reading rows.
    pub async fn describe_query_with_parameters(
        &self,
        profile_name: &str,
        tables: &[AnalyticsTableMetadata],
        sql: &str,
        parameters: HashMap<String, datafusion::scalar::ScalarValue>,
    ) -> Result<datafusion::arrow::datatypes::SchemaRef, AnalyticsError> {
        validate_read_only_query(sql)?;
        let _permit = self.concurrency.acquire().await.map_err(|_| {
            AnalyticsError::Unavailable("Analytics execution is shutting down".into())
        })?;
        tokio::time::timeout(QUERY_TIMEOUT, async {
            let context = self.build_context(profile_name, tables, None).await?;
            describe_in_context(&context, sql, parameters).await
        })
        .await
        .map_err(|_| AnalyticsError::DeadlineExceeded("Report validation timed out".into()))?
    }

    async fn build_context(
        &self,
        profile_name: &str,
        tables: &[AnalyticsTableMetadata],
        date_filter: Option<&ViewDateFilter>,
    ) -> Result<SessionContext, AnalyticsError> {
        if date_filter
            .is_some_and(|filter| !tables.iter().any(|table| table.table_name == filter.table))
        {
            return Err(AnalyticsError::FailedPrecondition(
                crate::i18n::text("server-final-57f7d1a9131b").into(),
            ));
        }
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
        super::money::register_currency_keeping_aggregates(&context)?;
        let schema = Arc::new(MemorySchemaProvider::new());

        for table in tables {
            let storage = table
                .source
                .as_ref()
                .and_then(|source| source.storage.as_ref());
            let provider = self
                .table_factory
                .table_provider(TableReference::partial(
                    storage.map_or_else(
                        || table.physical_schema.clone(),
                        |storage| storage.schema.clone(),
                    ),
                    storage.map_or_else(
                        || table.table_name.clone(),
                        |storage| storage.relation.clone(),
                    ),
                ))
                .await
                .map_err(|error| {
                    AnalyticsError::FailedPrecondition(crate::i18n::text_args(
                        "server-final-f7d409391616",
                        &[
                            ("v0", format!("{}", table.table_name)),
                            ("detail1", format!("{}", error)),
                        ],
                    ))
                })?;
            let provider = Arc::new(super::postgres_provider::PostgresProvider {
                inner: provider,
                db_pool: self.db_pool.clone(),
                table: table.id,
            });
            let view = alias_view(&context, provider, table)?;
            let view = match date_filter.filter(|filter| filter.table == table.table_name) {
                Some(filter) => date_filtered_view(&context, view, filter)?,
                None => view,
            };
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

async fn describe_in_context(
    context: &SessionContext,
    sql: &str,
    parameters: HashMap<String, datafusion::scalar::ScalarValue>,
) -> Result<datafusion::arrow::datatypes::SchemaRef, AnalyticsError> {
    validate_read_only_query(sql)?;
    let dataframe = context.sql(sql).await.map_err(map_query_error)?;
    let dataframe = dataframe
        .with_param_values(parameters)
        .map_err(map_query_error)?;
    super::money::reject_mixed_currency_unions(dataframe.logical_plan())?;
    Ok(dataframe.schema().inner().clone())
}

fn date_filtered_view(
    context: &SessionContext,
    provider: Arc<dyn TableProvider>,
    filter: &ViewDateFilter,
) -> Result<Arc<dyn TableProvider>, AnalyticsError> {
    use datafusion::arrow::datatypes::DataType;
    let schema = provider.schema();
    let field = schema.field_with_name(&filter.column).map_err(|_| {
        AnalyticsError::FailedPrecondition(crate::i18n::text("server-final-5bbf18c776cc").into())
    })?;
    if !matches!(field.data_type(), DataType::Date32 | DataType::Date64) {
        return Err(AnalyticsError::FailedPrecondition(
            crate::i18n::text("server-73ccd58fcdd7").into(),
        ));
    }
    let column = datafusion::logical_expr::cast(
        datafusion::logical_expr::Expr::Column(datafusion::common::Column::from_name(
            &filter.column,
        )),
        DataType::Date32,
    );
    context
        .read_table(provider)
        .map_err(map_query_error)?
        .filter(
            column
                .clone()
                .gt_eq(lit(datafusion::scalar::ScalarValue::Date32(Some(
                    filter.start,
                ))))
                .and(
                    column.lt_eq(lit(datafusion::scalar::ScalarValue::Date32(Some(
                        filter.end,
                    )))),
                ),
        )
        .map(|dataframe| dataframe.into_view())
        .map_err(map_query_error)
}

fn alias_view(
    context: &SessionContext,
    provider: Arc<dyn TableProvider>,
    table: &AnalyticsTableMetadata,
) -> Result<Arc<dyn TableProvider>, AnalyticsError> {
    // Money carries its currency as a label on its source field, so every
    // plan over the view keeps it; see `analytics::money`.
    let mut labels = HashMap::new();
    for column in table.columns.iter().filter(|column| column.field_type.is_money()) {
        let currency = column.currency.ok_or_else(|| {
            AnalyticsError::Internal(format!(
                "MONEY column '{}' of '{}' is missing its currency",
                column.display_name, table.table_name
            ))
        })?;
        labels.insert(
            column.physical_name.clone(),
            super::money::currency_label(currency),
        );
    }
    let provider: Arc<dyn TableProvider> = if labels.is_empty() {
        provider
    } else {
        Arc::new(super::labelled_table::LabelledTable::new(provider, labels))
    };
    let provider_schema = provider.schema();
    let provider_names = provider_schema
        .fields()
        .iter()
        .map(|field| field.name().as_str())
        .collect::<HashSet<_>>();
    let mut expressions = Vec::with_capacity(table.columns.len() + 2);
    let mut public_names = HashSet::new();

    if provider_names.contains("id") {
        public_names.insert("id".to_string());
        expressions.push(col("id"));
    }
    for column in &table.columns {
        if !provider_names.contains(column.physical_name.as_str()) {
            return Err(AnalyticsError::FailedPrecondition(crate::i18n::text_args(
                "server-final-9fba4cc6cad0",
                &[
                    ("v0", format!("{}", table.table_name)),
                    ("v1", format!("{}", column.display_name)),
                ],
            )));
        }
        ensure_unique_public_name(&mut public_names, &table.table_name, &column.display_name)?;
        let mut stored = col(&column.physical_name);
        if table
            .source
            .as_ref()
            .and_then(|source| source.storage.as_ref())
            .is_some_and(|storage| {
                storage.columns.iter().any(|spec| {
                    spec.physical_name == column.physical_name
                        && spec.column_type.text_representation()
                })
            })
        {
            stored = datafusion::logical_expr::cast(
                stored,
                datafusion::arrow::datatypes::DataType::Utf8,
            );
        }
        let public = if let Some((value, alias)) = column.option_aliases.iter().next() {
            let mut cases = when(stored.clone().eq(lit(value.clone())), lit(alias.clone()));
            for (value, alias) in column.option_aliases.iter().skip(1) {
                cases = cases.when(stored.clone().eq(lit(value.clone())), lit(alias.clone()));
            }
            cases.otherwise(stored).map_err(map_catalog_error)?
        } else {
            stored
        };
        expressions.push(public.alias(&column.display_name));
    }
    let storage = table
        .source
        .as_ref()
        .and_then(|source| source.storage.as_ref());
    let created_at = match storage {
        Some(storage) => storage.created_at.as_deref(),
        None => provider_names
            .contains("created_at")
            .then_some("created_at"),
    };
    if let Some(column) = created_at {
        ensure_unique_public_name(&mut public_names, &table.table_name, "created_at")?;
        expressions.push(col(column).alias("created_at"));
    } else if storage.is_some() {
        ensure_unique_public_name(&mut public_names, &table.table_name, "created_at")?;
        expressions.push(
            lit(datafusion::scalar::ScalarValue::TimestampMicrosecond(
                None,
                Some("UTC".into()),
            ))
            .alias("created_at"),
        );
    }

    let mut dataframe = context.read_table(provider).map_err(map_catalog_error)?;
    if storage.map_or_else(
        || provider_names.contains("deleted"),
        |storage| storage.deletion.is_soft_delete(),
    ) {
        dataframe = dataframe
            .filter(col("deleted").eq(lit(false)))
            .map_err(map_catalog_error)?;
    }
    if let Some(source) = &table.source {
        if let Some(crate::catalog::module_tables::table_spec::StorageSpec {
            row_scope: crate::catalog::module_tables::table_spec::RowScope::Profile { column },
            ..
        }) = &source.storage
        {
            dataframe = dataframe
                .filter(col(column).eq(lit(source.schema_id)))
                .map_err(map_catalog_error)?;
        }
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
) -> Result<(), AnalyticsError> {
    if public_names.insert(column_name.to_string()) {
        Ok(())
    } else {
        Err(AnalyticsError::FailedPrecondition(crate::i18n::text_args(
            "server-final-76be0c518406",
            &[
                ("v0", format!("{}", table_name)),
                ("v1", format!("{}", column_name)),
            ],
        )))
    }
}

/// Parses `sql` as exactly one read-only query and returns it, so callers can
/// inspect the same tree instead of parsing again.
pub(crate) fn validate_read_only_query(sql: &str) -> Result<Box<Query>, AnalyticsError> {
    if sql.trim().is_empty() {
        return Err(AnalyticsError::InvalidArgument(
            crate::i18n::text("server-final-517a07a36683").to_string(),
        ));
    }
    if sql.len() > MAX_SQL_BYTES {
        return Err(AnalyticsError::InvalidArgument(crate::i18n::text_args(
            "server-final-da45f15d8929",
            &[("v0", format!("{}", MAX_SQL_BYTES))],
        )));
    }

    let dialect = PostgreSqlDialect {};
    let mut statements = DFParser::parse_sql_with_dialect(sql, &dialect).map_err(|error| {
        AnalyticsError::InvalidArgument(crate::i18n::text_args(
            "server-final-09071c90f2b1",
            &[("detail0", format!("{}", error))],
        ))
    })?;
    if statements.len() != 1 {
        return Err(AnalyticsError::InvalidArgument(
            crate::i18n::text("server-final-5ebfa585db47").to_string(),
        ));
    }
    let query = match statements.pop_front() {
        Some(Statement::Statement(statement)) => match *statement {
            SqlStatement::Query(query) => query,
            _ => return Err(read_only_query_error()),
        },
        _ => return Err(read_only_query_error()),
    };
    if query.visit(&mut ReadOnlyQueryVisitor).is_break() {
        return Err(read_only_query_error());
    }
    Ok(query)
}

struct ReadOnlyQueryVisitor;

impl Visitor for ReadOnlyQueryVisitor {
    type Break = ();

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<Self::Break> {
        if query.locks.is_empty() {
            ControlFlow::Continue(())
        } else {
            ControlFlow::Break(())
        }
    }

    fn pre_visit_select(&mut self, select: &Select) -> ControlFlow<Self::Break> {
        if select.into.is_none() {
            ControlFlow::Continue(())
        } else {
            ControlFlow::Break(())
        }
    }

    fn pre_visit_statement(&mut self, statement: &SqlStatement) -> ControlFlow<Self::Break> {
        if matches!(statement, SqlStatement::Query(_)) {
            ControlFlow::Continue(())
        } else {
            ControlFlow::Break(())
        }
    }
}

fn read_only_query_error() -> AnalyticsError {
    AnalyticsError::PermissionDenied(crate::i18n::text("server-final-ad9e9233d6fa").to_string())
}

fn normalize_max_rows(requested: u32) -> Result<usize, AnalyticsError> {
    if requested == 0 {
        return Ok(DEFAULT_MAX_ROWS);
    }
    let requested = requested as usize;
    if requested > MAX_ROWS {
        return Err(AnalyticsError::InvalidArgument(crate::i18n::text_args(
            "server-final-324b04c16256",
            &[("v0", format!("{}", MAX_ROWS))],
        )));
    }
    Ok(requested)
}

fn map_catalog_error(error: datafusion::error::DataFusionError) -> AnalyticsError {
    AnalyticsError::FailedPrecondition(crate::i18n::text_args(
        "server-final-5070656cbb2a",
        &[("detail0", format!("{}", error))],
    ))
}

fn map_query_error(error: datafusion::error::DataFusionError) -> AnalyticsError {
    AnalyticsError::InvalidArgument(crate::i18n::text_args(
        "server-final-c9050b510748",
        &[("detail0", format!("{}", error))],
    ))
}

#[cfg(test)]
mod tests {
    use super::{
        DEFAULT_MAX_ROWS, MAX_ROWS, alias_view, normalize_max_rows, validate_read_only_query,
    };
    use crate::analytics::catalog::{
        AnalyticsColumnMetadata, AnalyticsLinkMetadata, AnalyticsTableMetadata,
    };
    use datafusion::arrow::array::{
        ArrayRef, BooleanArray, Decimal128Array, Int64Array, StringArray,
    };
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::datasource::MemTable;
    use datafusion::prelude::SessionContext;
    use std::collections::HashMap;
    use std::sync::Arc;

    #[tokio::test]
    async fn viewing_period_filters_source_rows_before_totals_and_discard_restores_them() {
        use datafusion::arrow::array::Date32Array;
        let schema = Arc::new(Schema::new(vec![
            Field::new("1", DataType::Date32, true),
            Field::new("2", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Date32Array::from(vec![Some(0), Some(1), Some(2), None])) as ArrayRef,
                Arc::new(Int64Array::from(vec![10, 20, 30, 40])) as ArrayRef,
            ],
        )
        .unwrap();
        let source = Arc::new(MemTable::try_new(schema, vec![vec![batch]]).unwrap());
        let table = AnalyticsTableMetadata {
            id: 1,
            table_name: "invoices".into(),
            physical_schema: "profile".into(),
            source: None,
            columns: [
                ("1", "Issued.On", common::field_type::FieldType::Date),
                ("2", "Amount", common::field_type::FieldType::Int),
            ]
                .into_iter()
                .map(|(physical, alias, kind)| AnalyticsColumnMetadata {
                    physical_name: physical.into(),
                    display_name: alias.into(),
                    field_type: kind,
                    rounding: common::money::MoneyRounding::None,
                    currency: None,
                    option_aliases: HashMap::new(),
                })
                .collect(),
            links: vec![],
            excluded_money_columns: vec![],
        };
        let context = SessionContext::new();
        let original = alias_view(&context, source, &table).unwrap();
        let filter = super::ViewDateFilter {
            table: "invoices".into(),
            column: "Issued.On".into(),
            start: 1,
            end: 2,
        };
        let narrowed = super::date_filtered_view(&context, original.clone(), &filter).unwrap();
        context.register_table("narrowed", narrowed).unwrap();
        context
            .register_table("original", original.clone())
            .unwrap();
        let sql = "SELECT SUM(\"Amount\") AS total FROM narrowed";
        let batches = context.sql(sql).await.unwrap().collect().await.unwrap();
        assert_eq!(
            batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            50
        );
        let batches = context
            .sql("SELECT SUM(\"Amount\") AS total FROM original")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            100
        );
        let same_day = super::ViewDateFilter {
            end: 1,
            ..filter.clone()
        };
        context
            .register_table(
                "same_day",
                super::date_filtered_view(&context, original.clone(), &same_day).unwrap(),
            )
            .unwrap();
        let batches = context
            .sql("SELECT SUM(\"Amount\") FROM same_day")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            20
        );
        assert!(
            super::date_filtered_view(
                &context,
                original.clone(),
                &super::ViewDateFilter {
                    column: "1".into(),
                    ..filter.clone()
                }
            )
            .is_err()
        );
        assert!(
            super::date_filtered_view(
                &context,
                original,
                &super::ViewDateFilter {
                    column: "Amount".into(),
                    ..filter
                }
            )
            .is_err()
        );
    }

    #[derive(Debug)]
    struct SchemaOnlyTable;

    #[tonic::async_trait]
    impl datafusion::catalog::TableProvider for SchemaOnlyTable {
        fn schema(&self) -> datafusion::arrow::datatypes::SchemaRef {
            Arc::new(Schema::new(vec![Field::new(
                "amount",
                DataType::Int64,
                false,
            )]))
        }

        fn table_type(&self) -> datafusion::logical_expr::TableType {
            datafusion::logical_expr::TableType::Base
        }

        async fn scan(
            &self,
            _state: &dyn datafusion::catalog::Session,
            _projection: Option<&Vec<usize>>,
            _filters: &[datafusion::logical_expr::Expr],
            _limit: Option<usize>,
        ) -> datafusion::common::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
            panic!("Report configuration validation must never scan records")
        }
    }

    #[tokio::test]
    async fn report_validation_binds_parameters_and_checks_columns_without_scanning() {
        let context = SessionContext::new();
        context
            .register_table("sales", Arc::new(SchemaOnlyTable))
            .unwrap();
        let values = HashMap::from([(
            "minimum".into(),
            datafusion::scalar::ScalarValue::Int64(Some(10)),
        )]);
        let schema = super::describe_in_context(
            &context,
            "SELECT SUM(amount) AS total FROM sales WHERE amount >= CAST($minimum AS BIGINT)",
            values,
        )
        .await
        .unwrap();
        assert_eq!(schema.field(0).name(), "total");
        assert_eq!(schema.field(0).data_type(), &DataType::Int64);
        assert!(
            super::describe_in_context(&context, "SELECT missing FROM sales", HashMap::new())
                .await
                .is_err()
        );
        assert!(
            super::describe_in_context(&context, "DELETE FROM sales", HashMap::new())
                .await
                .is_err()
        );
    }

    #[test]
    fn accepts_selects_and_ctes() {
        assert!(validate_read_only_query("SELECT 1").is_ok());
        assert!(
            validate_read_only_query("WITH totals AS (SELECT 1 AS n) SELECT n FROM totals").is_ok()
        );
        assert!(validate_read_only_query("SELECT 1 UNION ALL SELECT 2").is_ok());
        assert!(validate_read_only_query("VALUES (1), (2)").is_ok());
    }

    #[test]
    fn rejects_writes_and_multiple_statements() {
        assert!(validate_read_only_query("INSERT INTO invoices VALUES (1)").is_err());
        assert!(validate_read_only_query("SELECT 1; SELECT 2").is_err());
    }

    #[test]
    fn rejects_writes_disguised_as_queries() {
        assert!(validate_read_only_query("SELECT 1 INTO analytics_probe").is_err());
        assert!(
            validate_read_only_query(
                "WITH changed AS (INSERT INTO invoices VALUES (1) RETURNING *) SELECT * FROM changed"
            )
            .is_err()
        );
        assert!(validate_read_only_query("SELECT * FROM invoices FOR UPDATE").is_err());
    }

    #[test]
    fn normalizes_and_limits_row_count() {
        assert_eq!(normalize_max_rows(0).unwrap(), DEFAULT_MAX_ROWS);
        assert_eq!(normalize_max_rows(MAX_ROWS as u32).unwrap(), MAX_ROWS);
        assert!(normalize_max_rows(MAX_ROWS as u32 + 1).is_err());
    }

    #[tokio::test]
    async fn registered_analytics_view_enforces_profile_scope_and_column_allowlist() {
        use crate::catalog::module_tables::table_spec::*;
        use crate::catalog::shared::table_source::TableSource;
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("schema_id", DataType::Int64, false),
            Field::new("title", DataType::Utf8, false),
            Field::new("output", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef,
                Arc::new(Int64Array::from(vec![10, 20])) as ArrayRef,
                Arc::new(StringArray::from(vec!["Mine", "Other profile"])) as ArrayRef,
                Arc::new(StringArray::from(vec!["private output", "other output"])) as ArrayRef,
            ],
        )
        .unwrap();
        let provider = Arc::new(MemTable::try_new(schema, vec![vec![batch]]).unwrap());
        let table = AnalyticsTableMetadata {
            id: 7,
            table_name: "archive".into(),
            physical_schema: "first".into(),
            source: Some(TableSource {
                link_paths: None,
                schema_id: 10,
                schema: "first".into(),
                relation: "archive".into(),
                storage: Some(StorageSpec {
                    schema: "public".into(),
                    relation: "document_archive".into(),
                    columns: vec![ColumnSpec::new("title", ColumnType::Text)],
                    row_scope: RowScope::Profile {
                        column: "schema_id".into(),
                    },
                    row_writes: RowWritePolicy::Module,
                    links: Vec::new(),
                    projections: Vec::new(),
                    deletion: DeletionPolicy::None,
                    history: HistoryPolicy::CurrentOnly,
                    navigation: NavigationPolicy::Direct,
                    created_at: None,
                }),
            }),
            columns: vec![AnalyticsColumnMetadata {
                physical_name: "title".into(),
                display_name: "Document label".into(),
                field_type: common::field_type::FieldType::Text,
                rounding: common::money::MoneyRounding::None,
                currency: None,
                option_aliases: HashMap::new(),
            }],
            links: Vec::new(),
            excluded_money_columns: vec![],
        };
        let context = SessionContext::new();
        context
            .register_table("archive", alias_view(&context, provider, &table).unwrap())
            .unwrap();
        let batches = context
            .sql("SELECT \"Document label\", created_at FROM archive")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        assert_eq!(
            batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "Mine"
        );
        assert_eq!(batches[0].column(1).null_count(), 1);
        assert!(context.sql("SELECT schema_id FROM archive").await.is_err());
        assert!(context.sql("SELECT output FROM archive").await.is_err());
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
            physical_schema: "billing".to_string(),
            source: None,
            columns: vec![AnalyticsColumnMetadata {
                physical_name: "1".to_string(),
                display_name: "invoice_total".to_string(),
                field_type: common::field_type::FieldType::Int,
                rounding: common::money::MoneyRounding::None,
                currency: None,
                option_aliases: HashMap::new(),
            }],
            links: vec![AnalyticsLinkMetadata {
                linked_table: "customers".to_string(),
                physical_name: "1".to_string(),
                display_name: "invoice_total".to_string(),
            }],
            excluded_money_columns: vec![],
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

    #[tokio::test]
    async fn view_labels_money_so_its_sum_keeps_the_currency() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("1", DataType::Decimal128(10, 2), true),
        ]));
        let amounts = Decimal128Array::from(vec![1050, 2075])
            .with_precision_and_scale(10, 2)
            .unwrap();
        let columns = vec![
            Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef,
            Arc::new(amounts) as ArrayRef,
        ];
        let batch = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
        let provider = Arc::new(MemTable::try_new(schema, vec![vec![batch]]).unwrap());
        let table = AnalyticsTableMetadata {
            id: 1,
            table_name: "invoices".to_string(),
            physical_schema: "billing".to_string(),
            source: None,
            columns: vec![AnalyticsColumnMetadata {
                physical_name: "1".to_string(),
                display_name: "amount".to_string(),
                field_type: common::field_type::FieldType::Money,
                rounding: common::money::MoneyRounding::None,
                currency: Some(rusty_money::iso::EUR),
                option_aliases: HashMap::new(),
            }],
            links: Vec::new(),
            excluded_money_columns: vec![],
        };
        let context = SessionContext::new();
        crate::analytics::money::register_currency_keeping_aggregates(&context).unwrap();
        let view = alias_view(&context, provider, &table).unwrap();
        context.register_table("invoices", view).unwrap();

        let result = context
            .sql("SELECT SUM(amount) AS total FROM invoices")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            crate::analytics::money::currency_of(result[0].schema().field(0)),
            Some("EUR")
        );
        let total = result[0]
            .column(0)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap();
        assert_eq!(total.value_as_string(0), "31.25");
    }

    #[tokio::test]
    async fn view_exposes_only_public_option_aliases() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("deleted", DataType::Boolean, false),
            Field::new("1", DataType::Utf8, false),
        ]));
        let columns = vec![
            Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef,
            Arc::new(BooleanArray::from(vec![false, false])) as ArrayRef,
            Arc::new(StringArray::from(vec!["draft", "posted"])) as ArrayRef,
        ];
        let batch = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
        let provider = Arc::new(MemTable::try_new(schema, vec![vec![batch]]).unwrap());
        let table = AnalyticsTableMetadata {
            id: 1,
            table_name: "orders".to_string(),
            physical_schema: "sales".to_string(),
            source: None,
            columns: vec![AnalyticsColumnMetadata {
                physical_name: "1".to_string(),
                display_name: "status".to_string(),
                field_type: common::field_type::FieldType::Text,
                rounding: common::money::MoneyRounding::None,
                currency: None,
                option_aliases: HashMap::from([("draft".to_string(), "Rozpracované".to_string())]),
            }],
            links: Vec::new(),
            excluded_money_columns: vec![],
        };
        let context = SessionContext::new();
        let view = alias_view(&context, provider, &table).unwrap();
        context.register_table("orders", view).unwrap();

        let result = context
            .sql("SELECT status FROM orders ORDER BY id")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let statuses = result[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();

        assert_eq!(statuses.value(0), "Rozpracované");
        assert_eq!(statuses.value(1), "posted");
    }
}
