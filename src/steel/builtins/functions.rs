use crate::table_script::dependencies::AggregateOperation;
use rust_decimal::Decimal;
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use steel::rvals::{FromSteelVal, SteelVal};
#[cfg(test)]
use steel::rvals::IntoSteelVal;
use steel::steel_vm::engine::Engine;
use steel::steel_vm::register_fn::RegisterFn;
use thiserror::Error;
use tracing::{debug, error};

use super::money::{IsoMoney, ScriptMoney};
#[cfg(test)]
use super::money::SteelValue;

thread_local! {
    /// The request context the currently-running script may read from.
    ///
    /// The engine's column/variable functions read this thread-local instead of
    /// capturing a per-request `Arc<SteelContext>`.
    static STEEL_CONTEXT: RefCell<Option<Arc<SteelContext>>> = const { RefCell::new(None) };
}

/// Returns the context the currently-running script may read from, bumping the
/// `Arc` and releasing the borrow immediately so no `RefCell` borrow is held
/// across the blocking DB work inside `SteelContext`'s methods.
pub(crate) fn current_context() -> Result<Arc<SteelContext>, String> {
    STEEL_CONTEXT
        .with(|context| context.borrow().clone())
        .ok_or_else(|| "No active script context".to_string())
}

/// Sets `STEEL_CONTEXT` for the duration of a script run and restores the
/// previous value on drop (including on panic / early return).
pub(crate) struct ContextGuard {
    previous: Option<Arc<SteelContext>>,
}

impl ContextGuard {
    pub(crate) fn enter(context: Arc<SteelContext>) -> Self {
        let previous = STEEL_CONTEXT.with(|current| current.borrow_mut().replace(context));
        Self { previous }
    }
}

impl Drop for ContextGuard {
    fn drop(&mut self) {
        let previous = self.previous.take();
        STEEL_CONTEXT.with(|current| *current.borrow_mut() = previous);
    }
}

pub(crate) fn register(engine: &mut Engine) {
    debug!("Registering decimal math functions");
    steel_decimal::FunctionRegistry::register_all(engine);

    engine.register_fn(
        "steel_get_own_column",
        |column: String| -> Result<SteelVal, String> {
            debug!("steel_get_own_column called with column: '{}'", column);
            current_context()?
                .steel_get_own_column(&column)
                .map_err(|error| {
                    error!("steel_get_own_column failed: {:?}", error);
                    error.to_string()
                })
        },
    );

    engine.register_fn(
        "steel_get_linked_column",
        |link: String, column: String| -> Result<SteelVal, String> {
            debug!(
                "steel_get_linked_column called with link: '{}', column: '{}'",
                link, column
            );
            current_context()?
                .steel_get_linked_column(&link, &column)
                .map_err(|error| {
                    error!("steel_get_linked_column failed: {:?}", error);
                    error.to_string()
                })
        },
    );

    engine.register_fn(
        "steel_get_column",
        |table: String, column: String| -> Result<SteelVal, String> {
            debug!(
                "steel_get_column called with table: '{}', column: '{}'",
                table, column
            );
            current_context()?
                .steel_get_column(&table, &column)
                .map_err(|error| {
                    error!("steel_get_column failed: {:?}", error);
                    error.to_string()
                })
        },
    );

    engine.register_fn(
        "steel_related_aggregate",
        |operation: String,
         table: String,
         column: String,
         anchor: String|
         -> Result<SteelVal, String> {
            let operation = operation
                .parse::<AggregateOperation>()
                .map_err(|error| error.to_string())?;
            current_context()?
                .steel_related_aggregate(operation, &table, &column, &anchor)
                .map_err(|error| error.to_string())
        },
    );

    engine.register_fn(
        "steel_related_count_rows",
        |table: String, anchor: String| -> Result<SteelVal, String> {
            current_context()?
                .steel_related_count_rows(&table, &anchor)
                .map_err(|error| error.to_string())
        },
    );

    engine.register_fn(
        "steel_related_exists",
        |table: String, anchor: String| -> Result<SteelVal, String> {
            current_context()?
                .steel_related_exists(&table, &anchor)
                .map_err(|error| error.to_string())
        },
    );

    engine.register_fn(
        "quantity-add",
        |table: String, column: String, amount: SteelVal| -> Result<SteelVal, String> {
            current_context()?.record_quantity_effect(
                QuantityLedgerOperation::Add,
                table,
                column,
                &amount,
            )?;
            Ok(amount)
        },
    );
    engine.register_fn(
        "quantity-subtract",
        |table: String, column: String, amount: SteelVal| -> Result<SteelVal, String> {
            current_context()?.record_quantity_effect(
                QuantityLedgerOperation::Subtract,
                table,
                column,
                &amount,
            )?;
            Ok(amount)
        },
    );
    engine.register_fn(
        "boolean-contribute",
        |table: String, column: String, value: bool| -> Result<SteelVal, String> {
            current_context()?.record_boolean_effect(table, column, value)?;
            Ok(SteelVal::BoolV(value))
        },
    );
    engine.register_fn(
        "enum-push",
        |table: String, column: String, option: String, date: String| -> Result<SteelVal, String> {
            current_context()?.record_enum_effect(table, column, option.clone(), &date)?;
            Ok(SteelVal::StringV(option.into()))
        },
    );

    engine.register_fn("has-var?", |name: String| -> bool {
        current_context()
            .map(|context| context.has_variable(&name))
            .unwrap_or(false)
    });
}

#[derive(Debug, Error)]
pub enum FunctionError {
    #[error("Script requested undeclared column '{table}.{column}'")]
    UndeclaredColumn { table: String, column: String },
    #[error("Script requested undeclared aggregate '{operation}' on '{table}' via '{anchor}'")]
    UndeclaredAggregate {
        operation: AggregateOperation,
        table: String,
        anchor: String,
    },
}

#[derive(Clone, Debug)]
pub(crate) struct ScriptRead {
    pub own_row: bool,
    pub table: String,
    pub column: String,
    pub aggregate: Option<(AggregateOperation, String)>,
    pub value: ScriptValue,
}

#[derive(Clone, Debug, Default)]
pub struct SteelContext {
    own_column_values: HashMap<String, ScriptValue>,
    linked_column_values: HashMap<(String, String), ScriptValue>,
    column_values: HashMap<(String, String), ScriptValue>,
    reads: Option<Arc<Mutex<Vec<ScriptRead>>>>,
    aggregate_values: HashMap<(AggregateOperation, String, String, String), ScriptValue>,
    present_variables: HashSet<String>,
    target_money_currency: Option<String>,
    target_money_rounding: common::proto::kompress::table_definition::MoneyRounding,
    ledger_effects: Arc<Mutex<ScriptLedgerEffects>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QuantityLedgerOperation {
    Add,
    Subtract,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScriptLedgerAmount {
    Quantity(Decimal),
    Money(crate::column_types::money::IsoMoney),
}

impl ScriptLedgerAmount {
    fn is_positive(self) -> bool {
        match self {
            Self::Quantity(amount) => amount > Decimal::ZERO,
            Self::Money(amount) => amount.is_positive(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QuantityLedgerEffect {
    pub operation: QuantityLedgerOperation,
    pub target_table: String,
    pub target_column: String,
    pub amount: ScriptLedgerAmount,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BooleanLedgerEffect {
    pub target_table: String,
    pub target_column: String,
    pub value: bool,
}

/// One option pushed to an enum ledger column, dated by the pushing row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EnumLedgerEffect {
    pub target_table: String,
    pub target_column: String,
    pub option: String,
    pub date: jiff::civil::Date,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ScriptLedgerEffects {
    pub quantity: Vec<QuantityLedgerEffect>,
    pub boolean: Vec<BooleanLedgerEffect>,
    pub enumeration: Vec<EnumLedgerEffect>,
}

impl ScriptLedgerEffects {
    pub fn is_empty(&self) -> bool {
        self.quantity.is_empty() && self.boolean.is_empty() && self.enumeration.is_empty()
    }
}

pub use common::steel::ScriptValue;

impl SteelContext {
    pub fn new(
        column_values: HashMap<(String, String), ScriptValue>,
        aggregate_values: HashMap<(AggregateOperation, String, String, String), ScriptValue>,
        present_variables: HashSet<String>,
        target_money_currency: Option<String>,
    ) -> Self {
        Self {
            own_column_values: HashMap::new(),
            linked_column_values: HashMap::new(),
            column_values,
            reads: None,
            aggregate_values,
            present_variables,
            target_money_currency,
            target_money_rounding: common::proto::kompress::table_definition::MoneyRounding::None,
            ledger_effects: Arc::new(Mutex::new(ScriptLedgerEffects::default())),
        }
    }

    pub fn with_own_column_values(
        mut self,
        own_column_values: HashMap<String, ScriptValue>,
    ) -> Self {
        self.own_column_values = own_column_values;
        self
    }

    pub fn with_linked_column_values(
        mut self,
        linked_column_values: HashMap<(String, String), ScriptValue>,
    ) -> Self {
        self.linked_column_values = linked_column_values;
        self
    }

    pub(crate) fn record_reads(&mut self) {
        self.reads = Some(Arc::new(Mutex::new(Vec::new())));
    }

    pub(crate) fn recorded_reads(&self) -> Result<Vec<ScriptRead>, String> {
        match &self.reads {
            Some(reads) => reads.lock().map(|reads| reads.clone())
                .map_err(|_| "Script read state is unavailable".to_owned()),
            None => Ok(Vec::new()),
        }
    }

    fn record_read(
        &self,
        own_row: bool,
        table: &str,
        column: &str,
        aggregate: Option<(AggregateOperation, &str)>,
        value: &ScriptValue,
    ) {
        if let Some(reads) = &self.reads {
            reads.lock().unwrap_or_else(std::sync::PoisonError::into_inner).push(ScriptRead {
                own_row,
                table: table.to_owned(),
                column: column.to_owned(),
                aggregate: aggregate.map(|(operation, anchor)| (operation, anchor.to_owned())),
                value: value.clone(),
            });
        }
    }

    pub fn with_money_rounding(
        mut self,
        rounding: common::proto::kompress::table_definition::MoneyRounding,
    ) -> Self {
        self.target_money_rounding = rounding;
        self
    }

    pub fn target_money_rounding(&self) -> common::proto::kompress::table_definition::MoneyRounding {
        self.target_money_rounding
    }

    pub fn record_quantity_effect(
        &self,
        operation: QuantityLedgerOperation,
        target_table: String,
        target_column: String,
        value: &SteelVal,
    ) -> Result<(), String> {
        let amount = if let Ok(money) = ScriptMoney::from_steelval(value) {
            ScriptLedgerAmount::Money(*money.inner())
        } else {
            let quantity = common::steel::money::script_number(value)
                .map_err(|_| "Quantity ledger amount must be decimal or money".to_string())?;
            ScriptLedgerAmount::Quantity(quantity)
        };
        if !amount.is_positive() {
            return Err("Quantity ledger amount must be greater than zero".to_string());
        }
        self.ledger_effects
            .lock()
            .map_err(|_| "Script ledger effect state is unavailable".to_string())?
            .quantity
            .push(QuantityLedgerEffect {
                operation,
                target_table,
                target_column,
                amount,
            });
        Ok(())
    }

    pub fn record_boolean_effect(
        &self,
        target_table: String,
        target_column: String,
        value: bool,
    ) -> Result<(), String> {
        self.ledger_effects
            .lock()
            .map_err(|_| "Script ledger effect state is unavailable".to_string())?
            .boolean
            .push(BooleanLedgerEffect {
                target_table,
                target_column,
                value,
            });
        Ok(())
    }

    /// Whether the option belongs to the column is checked when the effect is
    /// applied, where the column's options are known.
    pub fn record_enum_effect(
        &self,
        target_table: String,
        target_column: String,
        option: String,
        date: &str,
    ) -> Result<(), String> {
        let date = date
            .trim()
            .parse::<jiff::civil::Date>()
            .map_err(|_| format!("Enum ledger date must be a date such as 2026-11-08, not '{date}'"))?;
        self.ledger_effects
            .lock()
            .map_err(|_| "Script ledger effect state is unavailable".to_string())?
            .enumeration
            .push(EnumLedgerEffect {
                target_table,
                target_column,
                option,
                date,
            });
        Ok(())
    }

    pub fn ledger_effects(&self) -> Result<ScriptLedgerEffects, String> {
        self.ledger_effects
            .lock()
            .map(|effects| effects.clone())
            .map_err(|_| "Script ledger effect state is unavailable".to_string())
    }

    pub fn steel_get_own_column(&self, column: &str) -> Result<SteelVal, SteelVal> {
        let value = self
            .own_column_values
            .get(column)
            .cloned()
            .ok_or_else(|| {
                SteelVal::StringV(
                    FunctionError::UndeclaredColumn {
                        table: "<own>".to_string(),
                        column: column.to_string(),
                    }
                    .to_string()
                    .into(),
                )
            })?;
        self.record_read(true, "", column, None, &value);
        value.into_steel_value()
    }

    pub fn steel_get_linked_column(&self, link: &str, column: &str) -> Result<SteelVal, SteelVal> {
        let value = self
            .linked_column_values
            .get(&(link.to_string(), column.to_string()))
            .cloned()
            .ok_or_else(|| {
                SteelVal::StringV(
                    FunctionError::UndeclaredColumn {
                        table: link.to_string(),
                        column: column.to_string(),
                    }
                    .to_string()
                    .into(),
                )
            })?;
        self.record_read(false, link, column, None, &value);
        value.into_steel_value()
    }

    pub fn steel_get_column(&self, table: &str, column: &str) -> Result<SteelVal, SteelVal> {
        let value = self
            .column_values
            .get(&(table.to_string(), column.to_string()))
            .cloned()
            .ok_or_else(|| {
                SteelVal::StringV(
                    FunctionError::UndeclaredColumn {
                        table: table.to_string(),
                        column: column.to_string(),
                    }
                    .to_string()
                    .into(),
                )
            })?;
        self.record_read(false, table, column, None, &value);
        value.into_steel_value()
    }

    pub fn steel_related_aggregate(
        &self,
        operation: AggregateOperation,
        table: &str,
        column: &str,
        anchor: &str,
    ) -> Result<SteelVal, SteelVal> {
        let value = self
            .aggregate_value(operation, table, column, anchor)
            .map_err(|error| SteelVal::StringV(error.to_string().into()))?;
        value.into_steel_value()
    }

    pub fn steel_related_count_rows(
        &self,
        table: &str,
        anchor: &str,
    ) -> Result<SteelVal, SteelVal> {
        self.steel_related_aggregate(AggregateOperation::CountRows, table, "", anchor)
    }

    pub fn steel_related_exists(&self, table: &str, anchor: &str) -> Result<SteelVal, SteelVal> {
        let value = self
            .aggregate_value(AggregateOperation::Exists, table, "", anchor)
            .map_err(|error| SteelVal::StringV(error.to_string().into()))?;
        value.into_steel_value()
    }

    pub fn has_variable(&self, name: &str) -> bool {
        self.present_variables.contains(name)
    }

    pub fn available_own_columns(&self) -> impl Iterator<Item = &String> {
        self.own_column_values.keys()
    }

    pub fn available_linked_columns(&self) -> impl Iterator<Item = &(String, String)> {
        self.linked_column_values.keys()
    }

    pub fn available_columns(&self) -> impl Iterator<Item = &(String, String)> {
        self.column_values.keys()
    }

    pub fn target_money_currency(&self) -> Option<&str> {
        self.target_money_currency.as_deref()
    }

    fn aggregate_value(
        &self,
        operation: AggregateOperation,
        table: &str,
        column: &str,
        anchor: &str,
    ) -> Result<ScriptValue, FunctionError> {
        let value = self.aggregate_values
            .get(&(
                operation,
                table.to_string(),
                column.to_string(),
                anchor.to_string(),
            ))
            .cloned()
            .ok_or_else(|| FunctionError::UndeclaredAggregate {
                operation,
                table: table.to_string(),
                anchor: anchor.to_string(),
            })?;
        self.record_read(false, table, column, Some((operation, anchor)), &value);
        Ok(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use steel_decimal::ScriptDecimal;

    #[test]
    fn script_reads_are_not_recorded_by_default() {
        let context = SteelContext::new(
            HashMap::from([(("orders".into(), "quantity".into()), ScriptValue::Decimal(Decimal::ONE))]),
            HashMap::new(), HashSet::new(), None,
        );
        context.steel_get_column("orders", "quantity").unwrap();
        assert!(context.reads.is_none());
        assert!(context.recorded_reads().unwrap().is_empty());
    }

    #[test]
    fn script_reads_keep_own_and_linked_inputs_in_reading_order() {
        let mut context = SteelContext::new(
            HashMap::from([
                (("orders".into(), "quantity".into()), ScriptValue::Decimal(Decimal::ONE)),
                (("product_link".into(), "price".into()), ScriptValue::Money(
                    crate::column_types::money::money_from_decimal(Decimal::new(120, 2), "EUR").unwrap(),
                )),
            ]),
            HashMap::new(), HashSet::new(), None,
        );
        context.record_reads();
        let execution_context = context.clone();
        execution_context.steel_get_column("orders", "quantity").unwrap();
        execution_context.steel_get_column("product_link", "price").unwrap();
        execution_context.steel_get_column("orders", "quantity").unwrap();
        let reads = context.recorded_reads().unwrap();
        assert_eq!(reads.len(), 3);
        assert_eq!((&*reads[0].table, &*reads[0].column), ("orders", "quantity"));
        assert_eq!((&*reads[1].table, &*reads[1].column), ("product_link", "price"));
        assert!(matches!(&reads[1].value, ScriptValue::Money(value) if common::iso_money::money_text(value) == "1.20"));
        assert_eq!(reads[2].table, "orders");
        assert!(reads.iter().all(|read| read.aggregate.is_none()));
    }

    #[test]
    fn script_reads_record_each_related_builtin() {
        let mut context = SteelContext::new(
            HashMap::new(),
            HashMap::from([
                ((AggregateOperation::Sum, "items".into(), "amount".into(), "orders".into()), ScriptValue::Decimal(Decimal::TEN)),
                ((AggregateOperation::CountRows, "items".into(), String::new(), "orders".into()), ScriptValue::Decimal(Decimal::ONE)),
                ((AggregateOperation::Exists, "items".into(), String::new(), "orders".into()), ScriptValue::Boolean(true)),
            ]),
            HashSet::new(), None,
        );
        context.steel_related_count_rows("items", "orders").unwrap();
        assert!(context.recorded_reads().unwrap().is_empty());
        context.record_reads();
        context.steel_related_aggregate(AggregateOperation::Sum, "items", "amount", "orders").unwrap();
        context.steel_related_count_rows("items", "orders").unwrap();
        context.steel_related_exists("items", "orders").unwrap();
        let reads = context.recorded_reads().unwrap();
        assert_eq!(reads.len(), 3);
        for (read, operation) in reads.iter().zip([AggregateOperation::Sum, AggregateOperation::CountRows, AggregateOperation::Exists]) {
            assert_eq!(read.aggregate, Some((operation, "orders".into())));
        }
    }

    #[test]
    fn money_quantity_effect_keeps_its_money_value() {
        let context = SteelContext::default();
        let money =
            crate::column_types::money::money_from_decimal(Decimal::new(125, 2), "USD").unwrap();
        let value = SteelValue::new(money).into_steelval().unwrap();
        context.record_quantity_effect(
            QuantityLedgerOperation::Add,
            "products".to_string(),
            "value".to_string(),
            &value,
        ).unwrap();
        assert_eq!(context.ledger_effects().unwrap().quantity[0].amount,
            ScriptLedgerAmount::Money(money));
    }

    #[test]
    fn native_float_quantity_effects_are_rejected() {
        let context = SteelContext::default();
        let error = context
            .record_quantity_effect(
                QuantityLedgerOperation::Add,
                "products".to_string(),
                "stock".to_string(),
                &SteelVal::NumV(0.1_f64 + 0.2_f64),
            )
            .expect_err("native floating-point quantities must never reach the ledger");

        assert!(error.contains("must be decimal or money"));
        assert!(context.ledger_effects().unwrap().quantity.is_empty());
    }
    #[test]
    fn quantity_effects_take_decimals_and_whole_numbers() {
        let context = SteelContext::default();
        let value = ScriptDecimal::new(Decimal::new(125, 2)).into_steelval().unwrap();
        context.record_quantity_effect(
            QuantityLedgerOperation::Add, "products".to_string(), "stock".to_string(), &value,
        ).unwrap();
        assert_eq!(context.ledger_effects().unwrap().quantity[0].amount,
            ScriptLedgerAmount::Quantity(Decimal::new(125, 2)));
        // A whole number such as `5` is a Steel integer; decimal text is no number.
        context.record_quantity_effect(
            QuantityLedgerOperation::Add, "products".to_string(), "stock".to_string(), &SteelVal::IntV(2),
        ).unwrap();
        assert_eq!(context.ledger_effects().unwrap().quantity[1].amount,
            ScriptLedgerAmount::Quantity(Decimal::from(2)));
        assert!(context.record_quantity_effect(
            QuantityLedgerOperation::Add, "products".to_string(), "stock".to_string(), &SteelVal::StringV("2".into()),
        ).is_err());
    }

    #[test]
    fn own_and_linked_reads_are_isolated_and_recorded_separately() {
        let mut context = SteelContext::new(HashMap::new(), HashMap::new(), HashSet::new(), None)
            .with_own_column_values(HashMap::from([(
                "1".to_string(),
                ScriptValue::Text("own-value".to_string()),
            )]))
            .with_linked_column_values(HashMap::from([(
                ("1".to_string(), "1".to_string()),
                ScriptValue::Text("linked-value".to_string()),
            )]));
        context.record_reads();

        assert_eq!(
            context.steel_get_own_column("1").unwrap(),
            SteelVal::StringV("own-value".into())
        );
        assert_eq!(
            context.steel_get_linked_column("1", "1").unwrap(),
            SteelVal::StringV("linked-value".into())
        );
        assert!(context.steel_get_own_column("missing").is_err());
        assert!(context.steel_get_linked_column("missing", "1").is_err());

        let reads = context.recorded_reads().unwrap();
        assert_eq!(reads.len(), 2);
        assert!(reads[0].own_row);
        assert_eq!(reads[0].column, "1");
        assert!(!reads[1].own_row);
        assert_eq!((&*reads[1].table, &*reads[1].column), ("1", "1"));
    }

}
