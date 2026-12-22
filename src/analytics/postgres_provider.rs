use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use datafusion::arrow::array::{AsArray, Array};
use datafusion::arrow::datatypes::{DataType, Int64Type, SchemaRef};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::{Column, DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType, Volatility, create_udf, when};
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

/// How many incomplete records an error names.
const NAMED_ROWS: usize = 10;

fn external(error: impl std::error::Error + Send + Sync + 'static) -> DataFusionError {
    DataFusionError::External(Box::new(error))
}

/// SqlTable compiles the filters into the SELECT it sends to PostgreSQL.
fn postgres_check(name: &str, arguments: Vec<DataType>, values: Vec<Expr>) -> Expr {
    let predicate = create_udf(
        name,
        arguments,
        DataType::Boolean,
        Volatility::Stable,
        Arc::new(|_| Err(DataFusionError::Plan(
            "Report readiness must be checked in the PostgreSQL scan".into(),
        ))),
    );
    predicate.call(values)
}

// The stable predicate raises on an unavailable field, never skips a row.
fn require_report_values(table: i64, columns: &BTreeSet<&str>) -> Result<Expr> {
    let fields = serde_json::to_string(columns).map_err(external)?;
    Ok(postgres_check(
        "public.require_report_values", vec![DataType::Int64, DataType::Utf8], vec![lit(table), lit(fields)],
    ))
}

/// Splits a report's rows by what is known. Only a row that settled values
/// already exclude may be left out while something it reads still waits.
struct Incomplete {
    /// Filters that read no waiting field. PostgreSQL can use its indexes.
    settled: Vec<Expr>,
    included: Vec<Expr>,
    waits: Expr,
}

impl Incomplete {
    fn new(table: i64, waiting: &BTreeSet<&str>, links: &HashMap<String, String>, filters: &[Expr]) -> Self {
        let waits = |field: &str| {
            let link = links.get(field).map_or(lit(ScalarValue::Int64(None)), |link| Expr::Column(Column::from_name(link)));
            postgres_check(
                "public.value_waits",
                vec![DataType::Int64, DataType::Int64, DataType::Utf8, DataType::Int64],
                vec![lit(table), Expr::Column(Column::from_name("id")), lit(field), link],
            )
        };
        let mut settled = Vec::new();
        let mut included = Vec::new();
        for filter in filters {
            let open = filter.column_refs().into_iter().map(|column| column.name.as_str())
                .filter(|name| waiting.contains(name)).collect::<BTreeSet<_>>();
            if open.is_empty() {
                settled.push(filter.clone());
            }
            included.push(open.into_iter().fold(filter.clone(), |filter, field| filter.or(waits(field))));
        }
        let waits = waiting.iter().map(|field| waits(field)).reduce(Expr::or).unwrap_or(lit(false));
        Self { settled, included, waits }
    }

    /// The rows of this report that are not complete yet.
    fn probe(&self) -> Vec<Expr> {
        self.included.iter().cloned().chain([self.waits.clone()]).collect()
    }

    /// CASE fixes the order. PostgreSQL may otherwise check a row before the
    /// filter that leaves it out.
    fn guarded(self) -> Result<Vec<Expr>> {
        let complete = postgres_check("public.require_complete_report_row", vec![DataType::Boolean], vec![self.waits]);
        let guard = match self.included.into_iter().reduce(Expr::and) {
            Some(included) => when(included, complete).otherwise(lit(false))?,
            None => complete,
        };
        Ok(self.settled.into_iter().chain([guard]).collect())
    }
}

impl PostgresProvider {
    /// Fails with the records that keep this report from being complete.
    async fn require_complete(
        &self,
        state: &dyn Session,
        incomplete: &Incomplete,
        fields: Vec<String>,
    ) -> Result<()> {
        let id = self.schema().index_of("id")?;
        let plan = self.inner.scan(state, Some(&vec![id]), &incomplete.probe(), Some(NAMED_ROWS + 1)).await?;
        let batches = datafusion::physical_plan::collect(plan, state.task_ctx()).await?;
        let mut rows = batches.iter().flat_map(|batch| batch.column(0).as_primitive::<Int64Type>().values().to_vec())
            .collect::<Vec<_>>();
        if rows.is_empty() { return Ok(()) }
        rows.sort_unstable();
        let more = rows.len() > NAMED_ROWS;
        rows.truncate(NAMED_ROWS);
        let mut names = rows.iter().map(|id| format!("#{id}")).collect::<Vec<_>>().join(", ");
        if more { names.push_str(" …"); }
        let table = sqlx::query_scalar::<_, String>("SELECT table_name FROM table_definitions WHERE id = $1")
            .bind(self.table).fetch_one(&self.db_pool).await.map_err(external)?;
        Err(DataFusionError::Plan(crate::i18n::text_args("server-query-waiting-rows", &[
            ("fields", fields.join(", ")), ("table", table), ("rows", names),
        ])))
    }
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
            let mut connection = self.db_pool.acquire().await.map_err(external)?;
            let mut unavailable = crate::table_script::live::unavailable_columns(&mut connection, self.table)
                .await.map_err(external)?;
            unavailable.retain(|field| fields.contains(field.physical.as_str()));
            let links = crate::table_script::live::lookup_links(&mut connection, self.table).await.map_err(external)?;
            drop(connection);
            // Without the link there is no telling which rows are complete.
            let traced = |field: &str| links.get(field).is_none_or(|link| schema.index_of(link).is_ok());
            if let Some(field) = unavailable.iter().find(|field| !field.waits() || !traced(&field.physical)) {
                return Err(DataFusionError::Plan(field.message()));
            }
            let waiting = unavailable.iter().map(|field| field.physical.as_str()).collect::<BTreeSet<_>>();
            if !waiting.is_empty() {
                let incomplete = Incomplete::new(self.table, &waiting, &links, filters);
                let names = unavailable.iter().map(|field| field.alias.clone()).collect();
                self.require_complete(state, &incomplete, names).await?;
                checked = incomplete.guarded()?;
            }
            let complete = fields.difference(&waiting).copied().collect::<BTreeSet<_>>();
            if !complete.is_empty() {
                checked.push(require_report_values(self.table, &complete)?);
            }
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

    #[test]
    fn a_filter_on_a_settled_field_decides_before_a_waiting_amount_is_checked() {
        let column = |name: &str| Expr::Column(Column::from_name(name));
        let filters = [column("1").eq(lit("A")), column("2").gt(lit(5_i64))];
        let incomplete = Incomplete::new(79, &BTreeSet::from(["2"]), &HashMap::new(), &filters);
        let render = |expr: &Expr| Unparser::new(&PostgreSqlDialect {}).expr_to_sql(expr).unwrap().to_string();
        let waits = r#"public.value_waits(79, "id", '2', NULL)"#;
        let included = format!(r#"(("1" = 'A') AND (("2" > 5) OR {waits}))"#);
        assert_eq!(incomplete.settled.iter().map(render).collect::<Vec<_>>(), [r#"("1" = 'A')"#]);
        assert_eq!(render(incomplete.guarded().unwrap().last().unwrap()), format!(
            "CASE WHEN {included} THEN public.require_complete_report_row({waits}) ELSE false END",
        ));
    }
}
