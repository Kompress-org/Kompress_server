//! Money inside the analytics engine.
//!
//! The engine only knows numbers, the same way Postgres only knows `NUMERIC`.
//! A money column therefore carries its currency as a label on its Arrow
//! field. Reading a column, filtering, sorting, joining and grouping keep the
//! label, and so do `SUM`, `MIN` and `MAX`; any other computation drops it and
//! its result is a plain number. A labelled result column leaves the server as
//! `IsoMoney`, so its amount has the one money spelling.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Result, ScalarValue};
use datafusion::execution::FunctionRegistry;
use datafusion::logical_expr::expr::{
    AggregateFunction, AggregateFunctionParams, WindowFunctionParams,
};
use datafusion::logical_expr::function::{
    AccumulatorArgs, AggregateFunctionSimplification, StateFieldsArgs,
};
use datafusion::logical_expr::utils::AggregateOrderSensitivity;
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, Documentation, Expr, GroupsAccumulator,
    LogicalPlan, Operator, ReversedUDAF, SetMonotonicity, Signature, StatisticsArgs,
};
use datafusion::prelude::SessionContext;

use crate::analytics::error::AnalyticsError;

/// Field metadata key holding the ISO currency of a money column.
pub(crate) const CURRENCY: &str = "komp_ac.currency";

/// Aggregates whose result is in the currency of their input.
const CURRENCY_KEEPING_AGGREGATES: [&str; 3] = ["sum", "min", "max"];

pub(crate) fn currency_of(field: &Field) -> Option<&str> {
    field.metadata().get(CURRENCY).map(String::as_str)
}

pub(crate) fn currency_label(currency: &str) -> HashMap<String, String> {
    HashMap::from([(CURRENCY.to_string(), currency.to_string())])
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

/// A `UNION` keeps the label of a column when only some of its branches carry
/// one, which would put a currency on values that are not in it. Branches
/// must agree: all in the same currency, or none money.
pub(crate) fn reject_mixed_currency_unions(plan: &LogicalPlan) -> Result<(), AnalyticsError> {
    let mut mixed = None;
    plan.apply_with_subqueries(|node| {
        let LogicalPlan::Union(union) = node else {
            return Ok(TreeNodeRecursion::Continue);
        };
        for (index, column) in union.schema.fields().iter().enumerate() {
            let mut currencies = union
                .inputs
                .iter()
                .filter_map(|input| input.schema().fields().get(index))
                .filter(|field| field.data_type() != &DataType::Null)
                .map(|field| currency_of(field));
            if let Some(first) = currencies.next()
                && currencies.any(|currency| currency != first)
            {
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

    fn set_monotonicity(&self, data_type: &DataType) -> SetMonotonicity {
        self.builtin().set_monotonicity(data_type)
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.builtin().documentation()
    }
}
