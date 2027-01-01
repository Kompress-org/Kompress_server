//! Money inside the analytics engine.
//!
//! The engine only knows numbers, the same way Postgres only knows `NUMERIC`.
//! A money column therefore carries its currency as a label on its Arrow
//! field. Reading a column, filtering, sorting, joining and grouping keep the
//! label, and so do negation, a cast to another decimal, `SUM`, `MIN` and
//! `MAX`: each result is still an amount in that currency. Any other
//! computation, or a cast to anything but a decimal, gives a plain number. A
//! labelled result column leaves the server as `IsoMoney`, so its amount has
//! the one money spelling.

use std::collections::HashMap;
use std::sync::Arc;

use common::iso_money::require_iso_currency_code;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::execution::FunctionRegistry;
use datafusion::logical_expr::expr::{
    AggregateFunction, AggregateFunctionParams, WindowFunctionParams,
};
use datafusion::logical_expr::function::{
    AccumulatorArgs, AggregateFunctionSimplification, StateFieldsArgs,
};
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::utils::AggregateOrderSensitivity;
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, ColumnarValue, DistinctHandling, Documentation,
    Expr, GroupsAccumulator, LogicalPlan, Operator, ReturnFieldArgs, ReversedUDAF,
    ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, SetMonotonicity, Signature, StatisticsArgs,
};
use datafusion::prelude::SessionContext;
use rusty_money::iso;

use crate::analytics::error::AnalyticsError;

/// Field metadata key holding the ISO currency of a money column.
pub(crate) const CURRENCY: &str = "kompress.currency";

/// Aggregates whose result is in the currency of their input.
const CURRENCY_KEEPING_AGGREGATES: [&str; 3] = ["sum", "min", "max"];

/// Functions that return one of their arguments. DataFusion gives the result
/// the label of the first argument that has one, even when the value came from
/// an argument in another currency or from a plain number.
const CURRENCY_DROPPING_FUNCTIONS: [&str; 3] = ["coalesce", "nvl", "nvl2"];

/// The currency of a money column. Only a decimal is an amount: DataFusion
/// keeps the label through any cast, but a money column cast to an integer, a
/// float or text is a plain number.
pub(crate) fn currency_of(field: &Field) -> Option<&str> {
    if !matches!(
        field.data_type(),
        DataType::Decimal128(_, _) | DataType::Decimal256(_, _)
    ) {
        return None;
    }
    field.metadata().get(CURRENCY).map(String::as_str)
}

/// The currency of a result column, parsed once before any row is sent. Only
/// [`currency_label`] writes the label, so an unknown code is a server bug.
pub(crate) fn result_currency(
    field: &Field,
) -> Result<Option<&'static iso::Currency>, AnalyticsError> {
    currency_of(field)
        .map(|code| require_iso_currency_code(code).map_err(AnalyticsError::Internal))
        .transpose()
}

pub(crate) fn currency_label(currency: &iso::Currency) -> HashMap<String, String> {
    HashMap::from([(CURRENCY.to_string(), currency.iso_alpha_code.to_string())])
}

/// Replaces the built-in `SUM`, `MIN` and `MAX` with versions that keep the
/// currency label, so `SUM(amount)` is money and not a bare number.
pub(crate) fn register_currency_keeping_aggregates(
    context: &SessionContext,
) -> Result<(), AnalyticsError> {
    for name in CURRENCY_KEEPING_AGGREGATES {
        let builtin = context
            .udaf(name)
            .map_err(|error| AnalyticsError::Internal(error.to_string()))?;
        context.register_udaf(AggregateUDF::new_from_impl(KeepsCurrency {
            inner: builtin.as_ref().clone(),
        }));
    }
    Ok(())
}

/// Replaces the built-in functions that would pass on the currency of one
/// argument with versions whose result is a plain number.
pub(crate) fn register_currency_dropping_functions(
    context: &SessionContext,
) -> Result<(), AnalyticsError> {
    for name in CURRENCY_DROPPING_FUNCTIONS {
        let builtin = context
            .udf(name)
            .map_err(|error| AnalyticsError::Internal(error.to_string()))?;
        context.register_udf(ScalarUDF::new_from_impl(DropsCurrency {
            inner: builtin.as_ref().clone(),
        }));
    }
    Ok(())
}

/// A `UNION` labels its result when any branch carries a label, and the last
/// one wins, which would put a currency on values that are not in it. Every
/// branch must be in the currency of the result: all in the same one, or none
/// money.
pub(crate) fn reject_mixed_currency_unions(plan: &LogicalPlan) -> Result<(), AnalyticsError> {
    let mut mixed = None;
    plan.apply_with_subqueries(|node| {
        let LogicalPlan::Union(union) = node else {
            return Ok(TreeNodeRecursion::Continue);
        };
        for (index, column) in union.schema.fields().iter().enumerate() {
            let currency = currency_of(column);
            let mut branches = union
                .inputs
                .iter()
                .filter_map(|input| input.schema().fields().get(index))
                .filter(|field| field.data_type() != &DataType::Null);
            if branches.any(|field| currency_of(field) != currency) {
                mixed = Some(column.name().clone());
                return Ok(TreeNodeRecursion::Stop);
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .map_err(|error| AnalyticsError::Internal(error.to_string()))?;
    match mixed {
        Some(column) => Err(AnalyticsError::InvalidArgument(format!(
            "UNION column '{column}' combines money of different currencies, or money with plain numbers"
        ))),
        None => Ok(()),
    }
}

/// A built-in aggregate whose result carries the currency of its input.
/// Everything else is the built-in's own behaviour.
#[derive(Debug, PartialEq, Eq, Hash)]
struct KeepsCurrency {
    inner: AggregateUDF,
}

impl KeepsCurrency {
    fn builtin(&self) -> &Arc<dyn AggregateUDFImpl> {
        self.inner.inner()
    }
}

impl AggregateUDFImpl for KeepsCurrency {
    fn name(&self) -> &str {
        self.builtin().name()
    }

    fn signature(&self) -> &Signature {
        self.builtin().signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        self.builtin().return_type(arg_types)
    }

    fn return_field(&self, arg_fields: &[FieldRef]) -> Result<FieldRef> {
        let field = self.builtin().return_field(arg_fields)?;
        let Some(currency) = arg_fields.first().and_then(|arg| currency_of(arg)) else {
            return Ok(field);
        };
        let currency = require_iso_currency_code(currency).map_err(DataFusionError::Internal)?;
        let mut metadata = field.metadata().clone();
        metadata.extend(currency_label(currency));
        Ok(Arc::new(field.as_ref().clone().with_metadata(metadata)))
    }

    fn accumulator(&self, acc_args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        self.builtin().accumulator(acc_args)
    }

    fn aliases(&self) -> &[String] {
        self.builtin().aliases()
    }

    fn schema_name(&self, params: &AggregateFunctionParams) -> Result<String> {
        self.builtin().schema_name(params)
    }

    fn human_display(&self, params: &AggregateFunctionParams) -> Result<String> {
        self.builtin().human_display(params)
    }

    fn window_function_schema_name(&self, params: &WindowFunctionParams) -> Result<String> {
        self.builtin().window_function_schema_name(params)
    }

    fn display_name(&self, params: &AggregateFunctionParams) -> Result<String> {
        self.builtin().display_name(params)
    }

    fn window_function_display_name(&self, params: &WindowFunctionParams) -> Result<String> {
        self.builtin().window_function_display_name(params)
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        self.builtin().state_fields(args)
    }

    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        self.builtin().groups_accumulator_supported(args)
    }

    fn groups_accumulator_supported_for_types(
        &self,
        arg_types: &[DataType],
        is_distinct: bool,
    ) -> Option<bool> {
        self.builtin()
            .groups_accumulator_supported_for_types(arg_types, is_distinct)
    }

    fn create_groups_accumulator(
        &self,
        args: AccumulatorArgs,
    ) -> Result<Box<dyn GroupsAccumulator>> {
        self.builtin().create_groups_accumulator(args)
    }

    fn create_sliding_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        self.builtin().create_sliding_accumulator(args)
    }

    fn with_beneficial_ordering(
        self: Arc<Self>,
        beneficial_ordering: bool,
    ) -> Result<Option<Arc<dyn AggregateUDFImpl>>> {
        Ok(Arc::clone(self.builtin())
            .with_beneficial_ordering(beneficial_ordering)?
            .map(|builtin| {
                Arc::new(KeepsCurrency {
                    inner: AggregateUDF::new_from_shared_impl(builtin),
                }) as Arc<dyn AggregateUDFImpl>
            }))
    }

    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        self.builtin().order_sensitivity()
    }

    fn simplify(&self) -> Option<AggregateFunctionSimplification> {
        self.builtin().simplify()
    }

    fn simplify_expr_op_literal(
        &self,
        agg_function: &AggregateFunction,
        arg: &Expr,
        op: Operator,
        lit: &Expr,
        arg_is_left: bool,
    ) -> Result<Option<Expr>> {
        self.builtin()
            .simplify_expr_op_literal(agg_function, arg, op, lit, arg_is_left)
    }

    fn reverse_expr(&self) -> ReversedUDAF {
        self.builtin().reverse_expr()
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        self.builtin().coerce_types(arg_types)
    }

    #[expect(deprecated)]
    fn is_nullable(&self) -> bool {
        self.builtin().is_nullable()
    }

    fn is_descending(&self) -> Option<bool> {
        self.builtin().is_descending()
    }

    fn value_from_stats(&self, statistics_args: &StatisticsArgs) -> Option<ScalarValue> {
        self.builtin().value_from_stats(statistics_args)
    }

    fn default_value(&self, data_type: &DataType) -> Result<ScalarValue> {
        self.builtin().default_value(data_type)
    }

    fn supports_null_handling_clause(&self) -> bool {
        self.builtin().supports_null_handling_clause()
    }

    fn supports_within_group_clause(&self) -> bool {
        self.builtin().supports_within_group_clause()
    }

    fn distinct_handling(&self) -> DistinctHandling {
        self.builtin().distinct_handling()
    }

    fn set_monotonicity(&self, data_type: &DataType) -> SetMonotonicity {
        self.builtin().set_monotonicity(data_type)
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.builtin().documentation()
    }
}

/// A built-in function whose result carries no currency. Everything else is
/// the built-in's own behaviour: these are all the methods the functions in
/// [`CURRENCY_DROPPING_FUNCTIONS`] implement.
#[derive(Debug, PartialEq, Eq, Hash)]
struct DropsCurrency {
    inner: ScalarUDF,
}

impl DropsCurrency {
    fn builtin(&self) -> &Arc<dyn ScalarUDFImpl> {
        self.inner.inner()
    }
}

impl ScalarUDFImpl for DropsCurrency {
    fn name(&self) -> &str {
        self.builtin().name()
    }

    fn aliases(&self) -> &[String] {
        self.builtin().aliases()
    }

    fn signature(&self) -> &Signature {
        self.builtin().signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        self.builtin().return_type(arg_types)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let field = self.builtin().return_field_from_args(args)?;
        let mut metadata = field.metadata().clone();
        metadata.remove(CURRENCY);
        Ok(Arc::new(field.as_ref().clone().with_metadata(metadata)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        self.builtin().invoke_with_args(args)
    }

    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        self.builtin().simplify(args, info)
    }

    fn short_circuits(&self) -> bool {
        self.builtin().short_circuits()
    }

    fn conditional_arguments<'a>(
        &self,
        args: &'a [Expr],
    ) -> Option<(Vec<&'a Expr>, Vec<&'a Expr>)> {
        self.builtin().conditional_arguments(args)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        self.builtin().coerce_types(arg_types)
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.builtin().documentation()
    }
}

#[cfg(test)]
mod tests {
    use super::{
        CURRENCY, currency_label, currency_of, register_currency_dropping_functions,
        register_currency_keeping_aggregates, reject_mixed_currency_unions, result_currency,
    };
    use crate::analytics::error::AnalyticsError;
    use crate::analytics::labelled_table::LabelledTable;
    use datafusion::arrow::array::{ArrayRef, Decimal128Array, Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::catalog::TableProvider;
    use datafusion::common::ScalarValue;
    use datafusion::datasource::MemTable;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use rusty_money::iso;
    use std::collections::HashMap;
    use std::sync::Arc;

    /// Rows `10.50`, `20.75` and `0.50`, once as `amount` in `currency` and
    /// once as `plain` numbers. The currency is labelled the way the server
    /// labels a money column.
    fn money_table(currency: &iso::Currency) -> Arc<dyn TableProvider> {
        let decimal = |name: &str| Field::new(name, DataType::Decimal128(10, 2), true);
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("kind", DataType::Utf8, false),
            decimal("amount"),
            decimal("plain"),
        ]));
        let cents = || -> ArrayRef {
            Arc::new(
                Decimal128Array::from(vec![1050, 2075, 50])
                    .with_precision_and_scale(10, 2)
                    .unwrap(),
            )
        };
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef,
                Arc::new(StringArray::from(vec!["a", "a", "b"])) as ArrayRef,
                cents(),
                cents(),
            ],
        )
        .unwrap();
        let table = Arc::new(MemTable::try_new(schema, vec![vec![batch]]).unwrap());
        let labels = HashMap::from([("amount".to_string(), currency_label(currency))]);
        Arc::new(LabelledTable::new(table, labels))
    }

    /// A context that parses and computes like the one the engine builds.
    fn context() -> SessionContext {
        let config = SessionConfig::new().set_str("datafusion.sql_parser.dialect", "PostgreSQL");
        let context = SessionContext::new_with_config(config);
        register_currency_keeping_aggregates(&context).unwrap();
        register_currency_dropping_functions(&context).unwrap();
        context.register_table("eur", money_table(iso::EUR)).unwrap();
        context.register_table("usd", money_table(iso::USD)).unwrap();
        context
    }

    /// The currency label of each result column of `sql`.
    async fn currencies(context: &SessionContext, sql: &str) -> Vec<Option<String>> {
        let dataframe = context.sql(sql).await.unwrap();
        dataframe
            .schema()
            .fields()
            .iter()
            .map(|field| currency_of(field).map(str::to_string))
            .collect()
    }

    async fn rows(context: &SessionContext, sql: &str) -> Vec<Vec<String>> {
        let batches = context.sql(sql).await.unwrap().collect().await.unwrap();
        batches
            .iter()
            .flat_map(|batch| {
                (0..batch.num_rows()).map(move |row| {
                    batch
                        .columns()
                        .iter()
                        .map(|column| array_value_to_string(column, row).unwrap())
                        .collect()
                })
            })
            .collect()
    }

    /// Binds the parameters first, as the engine does: until then the branches
    /// of a `UNION BY NAME` have the schema of the whole union.
    async fn check_unions(context: &SessionContext, sql: &str) -> Result<(), AnalyticsError> {
        let parameters = HashMap::<String, ScalarValue>::new();
        let dataframe = context.sql(sql).await.unwrap().with_param_values(parameters).unwrap();
        reject_mixed_currency_unions(dataframe.logical_plan())
    }

    fn eur() -> Option<String> {
        Some("EUR".to_string())
    }

    #[test]
    fn a_decimal_field_carries_its_currency_as_a_label() {
        let field = Field::new("amount", DataType::Decimal128(10, 2), true);
        assert_eq!(currency_of(&field), None);
        let labelled = field.with_metadata(currency_label(iso::EUR));
        assert_eq!(currency_of(&labelled), Some("EUR"));
        assert_eq!(
            currency_of(&labelled.clone().with_data_type(DataType::Decimal256(40, 2))),
            Some("EUR")
        );
        for plain in [DataType::Int64, DataType::Float64, DataType::Utf8] {
            assert_eq!(currency_of(&labelled.clone().with_data_type(plain)), None);
        }
    }

    #[test]
    fn a_result_column_parses_its_label_into_a_currency() {
        let field = Field::new("amount", DataType::Decimal128(10, 2), true);
        assert_eq!(result_currency(&field).unwrap(), None);
        assert_eq!(
            result_currency(&field.clone().with_metadata(currency_label(iso::EUR))).unwrap(),
            Some(iso::EUR)
        );
        let unknown = HashMap::from([(CURRENCY.to_string(), "EURO".to_string())]);
        assert!(matches!(
            result_currency(&field.with_metadata(unknown)),
            Err(AnalyticsError::Internal(_))
        ));
    }

    #[tokio::test]
    async fn reading_filtering_sorting_joining_and_grouping_keep_the_currency() {
        let context = context();
        assert_eq!(
            currencies(
                &context,
                "SELECT amount, amount AS total, plain FROM eur WHERE amount > 1 ORDER BY amount DESC"
            )
            .await,
            [eur(), eur(), None]
        );
        assert_eq!(
            currencies(
                &context,
                "SELECT e.amount, u.amount FROM eur e JOIN usd u ON e.amount = u.amount"
            )
            .await,
            [eur(), Some("USD".to_string())]
        );
        assert_eq!(
            currencies(&context, "SELECT kind, amount FROM eur GROUP BY kind, amount").await,
            [None, eur()]
        );
        assert_eq!(
            currencies(&context, "SELECT total FROM (SELECT amount AS total FROM eur) sub").await,
            [eur()]
        );
    }

    #[tokio::test]
    async fn sum_min_and_max_keep_the_currency_and_other_aggregates_drop_it() {
        let context = context();
        assert_eq!(
            currencies(
                &context,
                "SELECT SUM(amount), MIN(amount), MAX(amount), SUM(plain), AVG(amount), COUNT(amount) FROM eur"
            )
            .await,
            [eur(), eur(), eur(), None, None, None]
        );
        assert_eq!(
            currencies(
                &context,
                "SELECT kind, SUM(amount) AS total FROM eur GROUP BY kind HAVING SUM(amount) > 0"
            )
            .await,
            [None, eur()]
        );
        assert_eq!(
            currencies(
                &context,
                "SELECT SUM(amount) OVER (ORDER BY id), MAX(amount) OVER (), AVG(amount) OVER () FROM eur"
            )
            .await,
            [eur(), eur(), None]
        );
    }

    #[tokio::test]
    async fn computing_with_money_drops_the_currency() {
        let context = context();
        assert_eq!(
            currencies(
                &context,
                "SELECT amount * 2, amount + plain, amount - amount, \
                 CASE WHEN amount > 1 THEN amount END FROM eur"
            )
            .await,
            [None, None, None, None]
        );
    }

    #[tokio::test]
    async fn functions_that_pick_an_argument_drop_the_currency() {
        let context = context();
        assert_eq!(
            currencies(
                &context,
                "SELECT COALESCE(e.amount, u.amount), COALESCE(e.plain, e.amount), NVL(e.amount, e.plain), \
                 IFNULL(u.amount, e.amount), NVL2(e.amount, u.amount, e.amount) \
                 FROM eur e JOIN usd u ON e.id = u.id"
            )
            .await,
            [None, None, None, None, None]
        );
        assert_eq!(
            currencies(&context, "SELECT SUM(COALESCE(amount, plain)) FROM eur").await,
            [None]
        );
        assert_eq!(
            rows(
                &context,
                "SELECT kind, SUM(COALESCE(amount, plain)), SUM(NVL2(amount, plain, amount)) FROM eur GROUP BY kind ORDER BY kind"
            )
            .await,
            [["a", "31.25", "31.25"], ["b", "0.50", "0.50"]]
        );
    }

    #[tokio::test]
    async fn negation_and_decimal_casts_keep_the_currency_and_other_casts_drop_it() {
        let context = context();
        assert_eq!(
            currencies(
                &context,
                "SELECT -amount AS negated, CAST(amount AS DECIMAL(20, 4)), CAST(-amount AS DECIMAL(10, 0)) FROM eur"
            )
            .await,
            [eur(), eur(), eur()]
        );
        assert_eq!(
            currencies(
                &context,
                "SELECT CAST(amount AS BIGINT) AS whole, CAST(amount AS DOUBLE) AS float, CAST(amount AS VARCHAR) AS text FROM eur"
            )
            .await,
            [None, None, None]
        );
        assert_eq!(
            currencies(
                &context,
                "SELECT SUM(-amount), SUM(CAST(amount AS BIGINT)), MAX(CAST(amount AS DOUBLE)) FROM eur"
            )
            .await,
            [eur(), None, None]
        );
    }

    #[tokio::test]
    async fn currency_keeping_aggregates_compute_like_the_builtins() {
        let context = context();
        assert_eq!(
            rows(
                &context,
                "SELECT kind, SUM(amount), MIN(amount), MAX(amount) FROM eur GROUP BY kind ORDER BY kind"
            )
            .await,
            [
                ["a", "31.25", "10.50", "20.75"],
                ["b", "0.50", "0.50", "0.50"],
            ]
        );
        assert_eq!(
            rows(&context, "SELECT SUM(amount) OVER (ORDER BY id) FROM eur ORDER BY id").await,
            [["10.50"], ["31.25"], ["31.75"]]
        );
        assert_eq!(
            rows(&context, "SELECT SUM(amount), SUM(plain) FROM eur WHERE id > 99").await,
            [["", ""]]
        );
        assert_eq!(
            rows(
                &context,
                "SELECT SUM(DISTINCT amount), MIN(DISTINCT amount), MAX(DISTINCT amount) FROM eur"
            )
            .await,
            [["31.75", "0.50", "20.75"]]
        );
    }

    #[tokio::test]
    async fn unions_of_one_currency_or_of_plain_numbers_are_accepted() {
        let context = context();
        for sql in [
            "SELECT amount FROM eur UNION ALL SELECT amount FROM eur",
            "SELECT amount FROM eur UNION SELECT MAX(amount) FROM eur",
            "SELECT plain FROM eur UNION ALL SELECT plain FROM usd",
            "SELECT amount FROM eur UNION ALL SELECT NULL",
            "SELECT NULL UNION ALL SELECT amount FROM usd",
            "SELECT -amount FROM eur UNION ALL SELECT CAST(amount AS DECIMAL(20, 4)) FROM eur",
            "SELECT CAST(amount AS BIGINT) FROM eur UNION ALL SELECT 1",
            "SELECT CAST(amount AS DOUBLE) FROM eur UNION ALL SELECT CAST(amount AS DOUBLE) FROM usd",
            "SELECT amount FROM eur UNION ALL BY NAME SELECT id, amount FROM eur",
        ] {
            assert!(check_unions(&context, sql).await.is_ok(), "{sql}");
        }
        assert_eq!(
            currencies(&context, "SELECT amount FROM eur UNION ALL SELECT amount FROM eur").await,
            [eur()]
        );
    }

    #[tokio::test]
    async fn unions_mixing_currencies_or_money_with_plain_numbers_are_rejected() {
        let context = context();
        for sql in [
            "SELECT amount FROM eur UNION ALL SELECT amount FROM usd",
            "SELECT amount FROM eur UNION SELECT plain FROM eur",
            "SELECT plain FROM eur UNION ALL SELECT amount FROM eur",
            "SELECT amount FROM eur UNION ALL SELECT amount * 2 FROM eur",
            "SELECT -amount FROM eur UNION ALL SELECT CAST(amount AS DECIMAL(20, 4)) FROM usd",
            "SELECT amount FROM eur UNION ALL SELECT amount FROM eur UNION ALL SELECT amount FROM usd",
            "WITH amounts AS (SELECT amount FROM eur UNION ALL SELECT plain FROM eur) SELECT COUNT(*) FROM amounts",
            "SELECT id FROM eur WHERE amount IN (SELECT amount FROM eur UNION ALL SELECT amount FROM usd)",
            "SELECT amount FROM eur UNION ALL BY NAME SELECT amount FROM usd",
            "SELECT amount FROM eur UNION BY NAME SELECT plain AS amount FROM eur",
            "WITH amounts AS MATERIALIZED (SELECT amount FROM eur UNION ALL SELECT amount FROM usd) SELECT amount FROM amounts",
            // A cast to an integer keeps the label, and the union makes it a decimal again.
            "SELECT CAST(amount AS BIGINT) FROM eur UNION ALL SELECT plain FROM eur",
            "SELECT plain FROM eur UNION ALL SELECT CAST(amount AS BIGINT) FROM eur",
        ] {
            assert!(
                matches!(
                    check_unions(&context, sql).await,
                    Err(AnalyticsError::InvalidArgument(_))
                ),
                "{sql}"
            );
        }
    }

    #[tokio::test]
    async fn a_rejected_union_names_the_mixed_column() {
        let context = context();
        let error = check_unions(
            &context,
            "SELECT id, amount AS total FROM eur UNION ALL SELECT id, plain FROM eur",
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("'total'"), "{error}");
    }
}
