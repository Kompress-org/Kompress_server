use std::collections::BTreeSet;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType, Volatility, create_udf};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::prelude::lit;

#[derive(Debug)]
pub(super) struct PostgresProvider {
    pub(super) inner: Arc<dyn TableProvider>,
    pub(super) db_pool: sqlx::PgPool,
    pub(super) table: i64,
}

// SqlTable compiles the filters into the SELECT it sends to PostgreSQL.
// The stable predicate raises on an unavailable field, never skips a row.
fn require_report_values(table: i64, columns: &BTreeSet<&str>) -> Result<Expr> {
    let fields = serde_json::to_string(columns)
        .map_err(|error| DataFusionError::External(Box::new(error)))?;
    let predicate = create_udf(
        "public.require_report_values",
        vec![DataType::Int64, DataType::Utf8],
        DataType::Boolean,
        Volatility::Stable,
        Arc::new(|_| Err(DataFusionError::Plan(
            "Report readiness must be checked in the PostgreSQL scan".into(),
        ))),
    );
    Ok(predicate.call(vec![lit(table), lit(fields)]))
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
        let mut fields = schema.fields().iter().enumerate()
            .filter(|(index, _)| projection.is_none_or(|indices| indices.contains(index)))
            .map(|(_, field)| field.name().as_str()).collect::<BTreeSet<_>>();
        for filter in filters {
            fields.extend(filter.column_refs().into_iter().map(|column| column.name.as_str()));
        }
        let mut checked = filters.to_vec();
        if !fields.is_empty() {
            // Return the localized diagnostic before streaming when possible.
            let mut connection = self.db_pool.acquire().await
                .map_err(|error| DataFusionError::External(Box::new(error)))?;
            let unavailable = crate::table_script::live::unavailable_columns(&mut connection, self.table)
                .await.map_err(|error| DataFusionError::External(Box::new(error)))?;
            if let Some(field) = unavailable.iter().find(|field| fields.contains(field.physical.as_str())) {
                return Err(DataFusionError::Plan(field.message()));
            }
            checked.push(require_report_values(self.table, &fields)?);
        }
        let plan = self.inner.scan(state, projection, &checked, limit).await?;
        if projection.is_some_and(|columns| columns.is_empty()) {
            // The SQL provider uses SELECT 1 for an empty projection. Remove
            // its placeholder while preserving row counts, including empty batches.
            let expressions = Vec::<(Arc<dyn PhysicalExpr>, String)>::new();
            return Ok(Arc::new(ProjectionExec::try_new(expressions, plan)?));
        }
        Ok(plan)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::sql::unparser::{Unparser, dialect::PostgreSqlDialect};

    #[test]
    fn scan_checks_the_exact_table_and_physical_inputs_in_postgres() {
        let guard = require_report_values(79, &BTreeSet::from(["2", "1"])).unwrap();
        let rendered = Unparser::new(&PostgreSqlDialect {}).expr_to_sql(&guard).unwrap().to_string();
        assert_eq!(rendered, r#"public.require_report_values(79, '["1","2"]')"#);
    }
}
