use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::ProjectionExec;

#[derive(Debug)]
pub(super) struct PostgresProvider {
    pub(super) inner: Arc<dyn TableProvider>,
    pub(super) db_pool: sqlx::PgPool,
    pub(super) table: i64,
}

#[tonic::async_trait]
impl TableProvider for PostgresProvider {
    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }

    fn table_type(&self) -> TableType {
        self.inner.table_type()
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        self.inner.supports_filters_pushdown(filters)
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // The SQL provider reads physical values. A projection can include a
        // field through an aggregate, and a pushed predicate can read one
        // without projecting it. COUNT(*) needs neither.
        let schema = self.schema();
        let mut connection = self.db_pool.acquire().await
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
        let unavailable = crate::table_script::live::unavailable_columns(&mut connection, self.table)
            .await.map_err(|error| DataFusionError::External(Box::new(error)))?;
        drop(connection);
        for field in unavailable {
            let projected = projection.is_none_or(|indices| indices.iter().any(|&index| {
                schema.field(index).name() == &field.physical
            }));
            let filtered = filters.iter().any(|filter| {
                filter.column_refs().iter().any(|column| column.name == field.physical)
            });
            if projected || filtered {
                return Err(DataFusionError::Plan(field.message()));
            }
        }
        let plan = self.inner.scan(state, projection, filters, limit).await?;
        if projection.is_some_and(|columns| columns.is_empty()) {
            // The SQL provider uses SELECT 1 for an empty projection. Remove
            // its placeholder while preserving row counts, including empty batches.
            let expressions = Vec::<(Arc<dyn PhysicalExpr>, String)>::new();
            return Ok(Arc::new(ProjectionExec::try_new(expressions, plan)?));
        }
        Ok(plan)
    }
}
