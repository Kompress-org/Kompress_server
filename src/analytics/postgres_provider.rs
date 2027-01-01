use std::fmt;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Schema, SchemaRef};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::{Result, TableReference};
use datafusion::logical_expr::logical_plan::builder::LogicalTableSource;
use datafusion::logical_expr::{Expr, LogicalPlanBuilder, TableProviderFilterPushDown, TableType};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::sql::sqlparser::ast;
use datafusion::sql::unparser::Unparser;
use datafusion::sql::unparser::dialect::PostgreSqlDialect;
use datafusion_table_providers::sql::db_connection_pool::DbConnectionPool;
use datafusion_table_providers::sql::sql_provider_datafusion::{self, SqlExec, SqlTable};

pub(super) struct PostgresProvider<T: 'static, P: 'static>(SqlTable<T, P>);

impl<T, P> PostgresProvider<T, P> {
    /// Reads the columns of `table` from the database.
    pub(super) async fn open(
        pool: &Arc<dyn DbConnectionPool<T, P> + Send + Sync>,
        table: TableReference,
    ) -> sql_provider_datafusion::Result<Self> {
        let table = SqlTable::new("postgres", pool, table).await?;
        Ok(Self(table.with_dialect(Arc::new(PostgreSqlDialect {}))))
    }

    fn scan_sql(
        &self,
        projection: &[usize],
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<String> {
        let schema = self.0.schema();
        let plan = LogicalPlanBuilder::scan_with_filters(
            self.0.table_reference.clone(),
            Arc::new(LogicalTableSource::new(Arc::clone(&schema))),
            Some(projection.to_vec()),
            filters.to_vec(),
        )?
        .limit(0, limit)?
        .build()?;
        let mut statement = Unparser::new(&PostgreSqlDialect {}).plan_to_sql(&plan)?;
        round_decimals(&mut statement, &schema.project(projection)?);
        Ok(statement.to_string())
    }
}

/// Lets PostgreSQL round the decimals a scan reads. A `NUMERIC` column has no
/// scale of its own, so the SQL provider reads it with a fixed one, and a
/// single row with more places, such as `10 / 3`, would fail the whole query.
fn round_decimals(statement: &mut ast::Statement, columns: &Schema) {
    let ast::Statement::Query(query) = statement else {
        return;
    };
    let ast::SetExpr::Select(select) = query.body.as_mut() else {
        return;
    };
    for (item, column) in select.projection.iter_mut().zip(columns.fields()) {
        let DataType::Decimal128(precision, scale) = column.data_type() else {
            continue;
        };
        let ast::SelectItem::UnnamedExpr(value) = item else {
            continue;
        };
        let places = ast::ExactNumberInfo::PrecisionAndScale((*precision).into(), (*scale).into());
        *item = ast::SelectItem::ExprWithAlias {
            expr: ast::Expr::Cast {
                kind: ast::CastKind::Cast,
                expr: Box::new(value.clone()),
                data_type: ast::DataType::Numeric(places),
                format: None,
            },
            alias: ast::Ident::with_quote('"', column.name()),
        };
    }
}

impl<T, P> fmt::Debug for PostgresProvider<T, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("PostgresProvider").field(&self.0).finish()
    }
}

#[tonic::async_trait]
impl<T, P> TableProvider for PostgresProvider<T, P> {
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
        _: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = self.0.schema();
        let projection = match projection {
            Some(columns) => columns.to_vec(),
            None => (0..schema.fields().len()).collect(),
        };
        let plan = Arc::new(SqlExec::new(
            Some(&projection),
            &schema,
            self.0.clone_pool(),
            self.scan_sql(&projection, filters, limit)?,
            self.0.dialect_arc(),
        )?);
        if projection.is_empty() {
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
    use super::PostgresProvider;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::TableReference;
    use datafusion::prelude::{col, lit};
    use datafusion::sql::unparser::dialect::PostgreSqlDialect;
    use datafusion_table_providers::sql::db_connection_pool::dbconnection::DbConnection;
    use datafusion_table_providers::sql::db_connection_pool::{DbConnectionPool, JoinPushDown};
    use datafusion_table_providers::sql::sql_provider_datafusion::SqlTable;
    use std::sync::Arc;

    struct NoConnections;

    #[tonic::async_trait]
    impl DbConnectionPool<(), ()> for NoConnections {
        async fn connect(
            &self,
        ) -> Result<Box<dyn DbConnection<(), ()>>, Box<dyn std::error::Error + Send + Sync>> {
            Err("Building a query must not connect".into())
        }

        fn join_push_down(&self) -> JoinPushDown {
            JoinPushDown::Disallow
        }
    }

    fn invoices() -> PostgresProvider<(), ()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("1", DataType::Decimal128(38, 20), true),
            Field::new("2", DataType::Utf8, true),
        ]));
        let pool: Arc<dyn DbConnectionPool<(), ()> + Send + Sync> = Arc::new(NoConnections);
        let table = TableReference::partial("billing", "invoices");
        PostgresProvider(
            SqlTable::new_with_schema("postgres", &pool, schema, table)
                .with_dialect(Arc::new(PostgreSqlDialect {})),
        )
    }

    #[test]
    fn only_decimals_are_rounded_and_keep_their_name() {
        let sql = invoices().scan_sql(&[1, 2, 0], &[], None).unwrap();
        assert!(sql.contains(r#""1" AS NUMERIC(38,20)) AS "1","#), "{sql}");
        assert_eq!(sql.matches("CAST(").count(), 1, "{sql}");
    }

    #[test]
    fn filters_compare_the_stored_value_and_the_limit_stays_last() {
        let filters = [col("1").gt(lit(3_i64))];
        let sql = invoices().scan_sql(&[1], &filters, Some(5)).unwrap();
        let (columns, condition) = sql.split_once(" WHERE ").unwrap();
        assert!(columns.contains("CAST("), "{sql}");
        assert!(!condition.contains("CAST("), "{sql}");
        assert!(condition.ends_with(" LIMIT 5"), "{sql}");
    }
}
