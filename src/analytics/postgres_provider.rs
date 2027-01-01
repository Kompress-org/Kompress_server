//! Reads the tables of the database for the analytics engine.
//!
//! The provider crate has its own scan, `SqlExec`, but it does not work with
//! the rounding that decimals need, see [`Select::sql`]. It sorts by adding
//! `ORDER BY "1"` to the text of its query, where PostgreSQL takes `"1"` for
//! the rounded output column and no index helps. Here a query stays a value
//! until all its parts are known, and only then becomes SQL.

use std::fmt;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Column, Result, TableReference};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::logical_plan::builder::LogicalTableSource;
use datafusion::logical_expr::{
    Expr, LogicalPlan, LogicalPlanBuilder, Sort, SortExpr, TableProviderFilterPushDown, TableType,
    cast,
};
use datafusion::physical_expr::expressions::Column as OutputColumn;
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr, PhysicalSortExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
    SendableRecordBatchStream, SortOrderPushdownResult,
};
use datafusion::sql::unparser::Unparser;
use datafusion::sql::unparser::dialect::PostgreSqlDialect;
use datafusion_table_providers::postgres::DynPostgresConnectionPool;
use datafusion_table_providers::sql::sql_provider_datafusion::{
    self, SqlTable, default_filter_pushdown, get_stream,
};
use futures::TryStreamExt;

const DIALECT: PostgreSqlDialect = PostgreSqlDialect {};

pub(super) struct PostgresProvider {
    pool: Arc<DynPostgresConnectionPool>,
    table: TableReference,
    schema: SchemaRef,
}

impl PostgresProvider {
    /// Reads the columns of `table` from the database.
    pub(super) async fn open(
        pool: &Arc<DynPostgresConnectionPool>,
        table: TableReference,
    ) -> sql_provider_datafusion::Result<Self> {
        let columns = SqlTable::new("postgres", pool, table.clone()).await?;
        Ok(Self {
            pool: Arc::clone(pool),
            table,
            schema: columns.schema(),
        })
    }
}

impl fmt::Debug for PostgresProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PostgresProvider")
            .field("table", &self.table)
            .finish_non_exhaustive()
    }
}

#[tonic::async_trait]
impl TableProvider for PostgresProvider {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        Ok(default_filter_pushdown(filters, &DIALECT))
    }

    async fn scan(
        &self,
        _: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let select = Select {
            table: self.table.clone(),
            schema: Arc::clone(&self.schema),
            columns: match projection {
                Some(columns) => columns.to_vec(),
                None => (0..self.schema.fields().len()).collect(),
            },
            filters: filters.to_vec(),
            order: Vec::new(),
            limit,
        };
        let scan = PostgresScan::try_new(Arc::clone(&self.pool), select, Vec::new())?;
        Ok(Arc::new(scan))
    }
}

/// The query of one scan.
#[derive(Clone, Debug)]
struct Select {
    table: TableReference,
    /// All columns of the table.
    schema: SchemaRef,
    /// The columns to read, as positions in `schema`.
    columns: Vec<usize>,
    filters: Vec<Expr>,
    order: Vec<SortExpr>,
    limit: Option<usize>,
}

impl Select {
    /// The column as the table stores it. In `ORDER BY` its name alone would
    /// mean the output column.
    fn stored(&self, name: &str) -> Expr {
        Expr::Column(Column::new(Some(self.table.clone()), name))
    }

    /// Writes the query. PostgreSQL rounds the decimals: a `NUMERIC` column has
    /// no scale of its own, so the provider crate reads it with a fixed one, and
    /// a single value with more places, such as `10 / 3`, would fail the whole
    /// query. Filters and sorts use the stored value.
    fn sql(&self) -> Result<String> {
        let columns = self.columns.iter().map(|index| {
            let field = self.schema.field(*index);
            let stored = self.stored(field.name());
            match field.data_type() {
                decimal @ DataType::Decimal128(_, _) => {
                    cast(stored, decimal.clone()).alias(field.name())
                }
                _ => stored,
            }
        });
        let mut plan = LogicalPlanBuilder::scan_with_filters(
            self.table.clone(),
            Arc::new(LogicalTableSource::new(Arc::clone(&self.schema))),
            None,
            self.filters.clone(),
        )?
        .project(columns)?
        .build()?;
        if !self.order.is_empty() {
            // The builder would sort by the output columns or add the stored
            // ones to the result, so the sort is put on top as it is.
            plan = LogicalPlan::Sort(Sort {
                expr: self.order.clone(),
                input: Arc::new(plan),
                fetch: None,
            });
        }
        let plan = LogicalPlanBuilder::from(plan).limit(0, self.limit)?.build()?;
        Ok(Unparser::new(&DIALECT).plan_to_sql(&plan)?.to_string())
    }

    /// The same query sorted by `order`, or `None` when its rows have to be
    /// sorted after they are read.
    fn sorted(&self, order: &[PhysicalSortExpr]) -> Option<Self> {
        // A limited query has already chosen its rows.
        if order.is_empty() || self.limit.is_some() {
            return None;
        }
        let keys = order.iter().enumerate().map(|(index, key)| {
            let name = key.expr.downcast_ref::<OutputColumn>()?.name();
            let field = self.schema.field_with_name(name).ok()?;
            // Different stored values can round to the same number. The next
            // key would then not be in order among the rows that look equal.
            let rounded = matches!(field.data_type(), DataType::Decimal128(_, _));
            if rounded && index + 1 < order.len() {
                return None;
            }
            Some(SortExpr::new(
                self.stored(name),
                !key.options.descending,
                key.options.nulls_first,
            ))
        });
        Some(Self {
            order: keys.collect::<Option<_>>()?,
            ..self.clone()
        })
    }
}

/// Runs a [`Select`] and streams its rows.
struct PostgresScan {
    pool: Arc<DynPostgresConnectionPool>,
    select: Select,
    sql: String,
    properties: Arc<PlanProperties>,
}

impl PostgresScan {
    /// `order` is the order of the result of `select`, empty when it has none.
    fn try_new(
        pool: Arc<DynPostgresConnectionPool>,
        select: Select,
        order: Vec<PhysicalSortExpr>,
    ) -> Result<Self> {
        let schema = Arc::new(select.schema.project(&select.columns)?);
        let properties = PlanProperties::new(
            EquivalenceProperties::new_with_orderings(schema, [order]),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        );
        Ok(Self {
            pool,
            sql: select.sql()?,
            select,
            properties: Arc::new(properties),
        })
    }
}

impl fmt::Debug for PostgresScan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "PostgresScan sql={}", self.sql)
    }
}

impl DisplayAs for PostgresScan {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "PostgresScan sql={}", self.sql)
    }
}

impl ExecutionPlan for PostgresScan {
    fn name(&self) -> &str {
        "PostgresScan"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        _: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    /// The sort above stays and only passes the rows on, because it also holds
    /// the limit of the query.
    fn try_pushdown_sort(
        &self,
        order: &[PhysicalSortExpr],
    ) -> Result<SortOrderPushdownResult<Arc<dyn ExecutionPlan>>> {
        let Some(select) = self.select.sorted(order) else {
            return Ok(SortOrderPushdownResult::Unsupported);
        };
        let sorted = Self::try_new(Arc::clone(&self.pool), select, order.to_vec())?;
        Ok(SortOrderPushdownResult::Inexact {
            inner: Arc::new(sorted),
        })
    }

    fn execute(&self, _: usize, _: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let schema = self.schema();
        let rows = get_stream(
            Arc::clone(&self.pool),
            self.sql.clone(),
            Arc::clone(&schema),
        );
        let rows = futures::stream::once(rows).try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, rows)))
    }
}

#[cfg(test)]
mod tests {
    use super::Select;
    use datafusion::arrow::compute::SortOptions;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::TableReference;
    use datafusion::physical_expr::PhysicalSortExpr;
    use datafusion::physical_expr::expressions::{Column, NotExpr};
    use datafusion::prelude::{col, lit};
    use std::sync::Arc;

    const ID: usize = 0;
    const AMOUNT: usize = 1;
    const NAME: usize = 2;

    fn invoices(columns: &[usize]) -> Select {
        Select {
            table: TableReference::partial("billing", "invoices"),
            schema: Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("1", DataType::Decimal128(38, 20), true),
                Field::new("2", DataType::Utf8, true),
            ])),
            columns: columns.to_vec(),
            filters: Vec::new(),
            order: Vec::new(),
            limit: None,
        }
    }

    fn descending(name: &str, index: usize) -> PhysicalSortExpr {
        let options = SortOptions {
            descending: true,
            nulls_first: false,
        };
        PhysicalSortExpr::new(Arc::new(Column::new(name, index)), options)
    }

    #[test]
    fn only_decimals_are_rounded_and_keep_their_name() {
        assert_eq!(
            invoices(&[AMOUNT, NAME, ID]).sql().unwrap(),
            r#"SELECT CAST("invoices"."1" AS DECIMAL(38,20)) AS "1", "invoices"."2", "invoices"."id" FROM "billing"."invoices""#
        );
    }

    #[test]
    fn a_scan_of_no_columns_still_returns_every_row() {
        assert_eq!(
            invoices(&[]).sql().unwrap(),
            r#"SELECT FROM "billing"."invoices""#
        );
    }

    #[test]
    fn filters_compare_the_stored_value() {
        let select = Select {
            filters: vec![col("1").gt(lit(3_i64)), col("2").eq(lit("a LIMIT b"))],
            limit: Some(5),
            ..invoices(&[AMOUNT])
        };
        assert_eq!(
            select.sql().unwrap(),
            r#"SELECT CAST("invoices"."1" AS DECIMAL(38,20)) AS "1" FROM "billing"."invoices" WHERE (("invoices"."1" > 3) AND ("invoices"."2" = 'a LIMIT b')) LIMIT 5"#
        );
    }

    #[test]
    fn sorting_uses_the_stored_value_and_not_the_rounded_column() {
        let order = [descending("2", 0), descending("1", 1)];
        let select = invoices(&[NAME, AMOUNT]).sorted(&order).unwrap();
        assert_eq!(
            select.sql().unwrap(),
            r#"SELECT "invoices"."2", CAST("invoices"."1" AS DECIMAL(38,20)) AS "1" FROM "billing"."invoices" ORDER BY "invoices"."2" DESC NULLS LAST, "invoices"."1" DESC NULLS LAST"#
        );
    }

    #[test]
    fn rows_that_postgres_cannot_put_in_order_are_sorted_after_reading() {
        let select = invoices(&[ID, AMOUNT, NAME]);
        let limited = Select {
            limit: Some(5),
            ..select.clone()
        };
        assert!(limited.sorted(&[descending("id", ID)]).is_none());
        // Two amounts can be equal only after rounding.
        let amount_first = [descending("1", AMOUNT), descending("id", ID)];
        assert!(select.sorted(&amount_first).is_none());
        let computed = PhysicalSortExpr::new_default(Arc::new(NotExpr::new(Arc::new(
            Column::new("id", ID),
        ))));
        assert!(select.sorted(&[computed]).is_none());
    }
}
