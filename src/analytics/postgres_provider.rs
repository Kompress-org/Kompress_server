use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::Result;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::ProjectionExec;

#[derive(Debug)]
pub(super) struct PostgresProvider(pub Arc<dyn TableProvider>);

#[tonic::async_trait]
impl TableProvider for PostgresProvider {
    fn schema(&self) -> SchemaRef {
        self.0.schema()
    }

    fn table_type(&self) -> TableType {
        self.0.table_type()
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        self.0.supports_filters_pushdown(filters)
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let plan = self.0.scan(state, projection, filters, limit).await?;
        if projection.is_some_and(|columns| columns.is_empty()) {
            // The SQL provider uses SELECT 1 for an empty projection. Remove
            // its placeholder while preserving row counts, including empty batches.
            let expressions = Vec::<(Arc<dyn PhysicalExpr>, String)>::new();
            return Ok(Arc::new(ProjectionExec::try_new(expressions, plan)?));
        }
        Ok(plan)
    }
}
