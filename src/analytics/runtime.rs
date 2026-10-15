use crate::analytics::catalog::{AnalyticsTableMetadata, load_profile_catalog};
use crate::analytics::engine::{AnalyticsEngine, PreparedAnalyticsQuery};
use crate::analytics::error::AnalyticsError;
use sqlx::PgPool;

/// Cloneable, in-process entry point for analytics catalog and query access.
///
/// A runtime shares its database pool and DataFusion engine across clones. It
/// should be constructed once at an application boundary and passed to gRPC
/// and internal consumers instead of constructing an engine for each query.
#[derive(Clone)]
pub struct AnalyticsRuntime {
    db_pool: PgPool,
    engine: AnalyticsEngine,
}

impl AnalyticsRuntime {
    /// Creates an internal analytics API over an existing shared engine.
    pub fn new(db_pool: PgPool, engine: AnalyticsEngine) -> Self {
        Self { db_pool, engine }
    }

    /// The pool this runtime reads catalogs from, for callers that need to
    /// resolve permissions against the same database.
    pub fn db_pool(&self) -> &PgPool {
        &self.db_pool
    }

    /// Returns the alias-based catalog visible to analytics SQL for a profile.
    ///
    /// This method performs no authorization. A caller acting for a user must
    /// authorize analytics access before invoking it.
    pub async fn catalog(
        &self,
        profile_name: &str,
    ) -> Result<Vec<AnalyticsTableMetadata>, AnalyticsError> {
        load_profile_catalog(&self.db_pool, profile_name).await
    }

    /// Executes one read-only SQL query and returns bounded Arrow batches.
    ///
    /// The returned query enforces the same row limit, execution timeout, and
    /// shared concurrency limit used by the gRPC endpoint. Keep it alive while
    /// consuming batches; dropping it cancels consumption and releases its
    /// concurrency permit.
    ///
    /// This method performs no authorization. SQL should use public table and
    /// column aliases returned by [`Self::catalog`], not physical column names.
    pub async fn execute(
        &self,
        profile_name: &str,
        sql: &str,
        requested_max_rows: u32,
    ) -> Result<PreparedAnalyticsQuery, AnalyticsError> {
        let tables = self.catalog(profile_name).await?;
        self.engine
            .prepare_query(profile_name, &tables, sql, requested_max_rows)
            .await
    }

    /// Prepares a query against an explicit catalog subset. Restricting the
    /// catalog is how analytics honours table permissions: a table the caller
    /// may not read is absent from the query's namespace entirely, so no SQL
    /// can reach it, not even inside an aggregate.
    pub async fn execute_with_catalog(
        &self,
        profile_name: &str,
        tables: &[AnalyticsTableMetadata],
        sql: &str,
        requested_max_rows: u32,
    ) -> Result<PreparedAnalyticsQuery, AnalyticsError> {
        self.engine
            .prepare_query(profile_name, tables, sql, requested_max_rows)
            .await
    }

    pub async fn describe_with_parameters(
        &self,
        profile_name: &str,
        tables: &[AnalyticsTableMetadata],
        sql: &str,
        parameters: std::collections::HashMap<String, datafusion::scalar::ScalarValue>,
    ) -> Result<datafusion::arrow::datatypes::SchemaRef, AnalyticsError> {
        self.engine
            .describe_query_with_parameters(profile_name, tables, sql, parameters)
            .await
    }

    pub async fn execute_with_date_filter(
        &self,
        profile_name: &str,
        tables: &[AnalyticsTableMetadata],
        sql: &str,
        requested_max_rows: u32,
        parameters: std::collections::HashMap<String, datafusion::scalar::ScalarValue>,
        date_filter: Option<&crate::analytics::engine::ViewDateFilter>,
    ) -> Result<PreparedAnalyticsQuery, AnalyticsError> {
        self.engine
            .prepare_query_with_date_filter(
                profile_name,
                tables,
                sql,
                requested_max_rows,
                parameters,
                date_filter,
            )
            .await
    }

    pub async fn execute_with_parameters(
        &self,
        profile_name: &str,
        tables: &[AnalyticsTableMetadata],
        sql: &str,
        requested_max_rows: u32,
        parameters: std::collections::HashMap<String, datafusion::scalar::ScalarValue>,
    ) -> Result<PreparedAnalyticsQuery, AnalyticsError> {
        self.engine
            .prepare_query_with_parameters(
                profile_name,
                tables,
                sql,
                requested_max_rows,
                parameters,
            )
            .await
    }
}
