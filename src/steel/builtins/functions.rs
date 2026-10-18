use crate::table_script::dependencies::AggregateOperation;
use rust_decimal::Decimal;
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use steel::rvals::{FromSteelVal, IntoSteelVal, SteelVal};
use steel::steel_vm::engine::Engine;
use steel::steel_vm::register_fn::RegisterFn;
use thiserror::Error;
use tracing::{debug, error};

use super::money::{IsoMoney, ScriptMoney, SteelValue, parse_decimal_exact};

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
    common::steel::decimal::register(engine);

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

#[derive(Clone, Debug, Default)]
pub struct SteelContext {
    column_values: HashMap<(String, String), ScriptValue>,
    aggregate_values: HashMap<(AggregateOperation, String, String, String), ScriptValue>,
    present_variables: HashSet<String>,
    target_money_currency: Option<String>,
    target_money_rounding: common::proto::komp_ac::table_definition::MoneyRounding,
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

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ScriptLedgerEffects {
    pub quantity: Vec<QuantityLedgerEffect>,
    pub boolean: Vec<BooleanLedgerEffect>,
}

impl ScriptLedgerEffects {
    pub fn is_empty(&self) -> bool {
        self.quantity.is_empty() && self.boolean.is_empty()
    }
}

#[derive(Clone, Debug)]
pub enum ScriptValue {
    Plain(String),
    Boolean(bool),
    Money(IsoMoney),
}

impl ScriptValue {
    fn into_steel_value(self) -> Result<SteelVal, SteelVal> {
        match self {
            Self::Plain(value) => Ok(SteelVal::StringV(value.into())),
            Self::Boolean(value) => Ok(SteelVal::BoolV(value)),
            Self::Money(value) => {
                SteelValue::new(value)
                    .into_steelval()
                    .map_err(|error| SteelVal::StringV(error.to_string().into()))
            }
        }
    }
}

impl SteelContext {
    pub fn new(
        column_values: HashMap<(String, String), ScriptValue>,
        aggregate_values: HashMap<(AggregateOperation, String, String, String), ScriptValue>,
        present_variables: HashSet<String>,
        target_money_currency: Option<String>,
    ) -> Self {
        Self {
            column_values,
            aggregate_values,
            present_variables,
            target_money_currency,
            target_money_rounding: common::proto::komp_ac::table_definition::MoneyRounding::None,
            ledger_effects: Arc::new(Mutex::new(ScriptLedgerEffects::default())),
        }
    }

    pub fn with_money_rounding(
        mut self,
        rounding: common::proto::komp_ac::table_definition::MoneyRounding,
    ) -> Self {
        self.target_money_rounding = rounding;
        self
    }

    pub fn target_money_rounding(&self) -> common::proto::komp_ac::table_definition::MoneyRounding {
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
            let value = match value {
                SteelVal::StringV(value) => value.to_string(),
                SteelVal::IntV(value) => value.to_string(),
                SteelVal::NumV(value) => {
                    return Err(crate::i18n::text_args(
                        "server-template-516923af702d",
                        &[("v0", format!("{:?}", value))],
                    ));
                }
                _ => return Err("Quantity ledger amount must be numeric or money".to_string()),
            };
            ScriptLedgerAmount::Quantity(
                parse_decimal_exact(&value).map_err(|_| {
                    crate::i18n::text_args(
                        "server-detail-9ffc7dcf28d3",
                        &[("v0", format!("{}", value))],
                    )
                })?,
            )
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

    pub fn ledger_effects(&self) -> Result<ScriptLedgerEffects, String> {
        self.ledger_effects
            .lock()
            .map(|effects| effects.clone())
            .map_err(|_| "Script ledger effect state is unavailable".to_string())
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
        if matches!(operation, AggregateOperation::Any | AggregateOperation::All) {
            let ScriptValue::Plain(value) = value else {
                return Err(SteelVal::StringV(
                    "Boolean aggregate unexpectedly returned money".into(),
                ));
            };
            Ok(SteelVal::BoolV(matches!(
                value.as_str(),
                "true" | "t" | "1"
            )))
        } else {
            value.into_steel_value()
        }
    }

    pub fn steel_related_count_rows(
        &self,
        table: &str,
        anchor: &str,
    ) -> Result<SteelVal, SteelVal> {
        self.aggregate_value(AggregateOperation::CountRows, table, "", anchor)
            .map_err(|error| SteelVal::StringV(error.to_string().into()))?
            .into_steel_value()
    }

    pub fn steel_related_exists(&self, table: &str, anchor: &str) -> Result<SteelVal, SteelVal> {
        let value = self
            .aggregate_value(AggregateOperation::Exists, table, "", anchor)
            .map_err(|error| SteelVal::StringV(error.to_string().into()))?;
        let ScriptValue::Plain(value) = value else {
            return Err(SteelVal::StringV(
                "Exists aggregate unexpectedly returned money".into(),
            ));
        };
        Ok(SteelVal::BoolV(matches!(
            value.as_str(),
            "true" | "t" | "1"
        )))
    }

    pub fn has_variable(&self, name: &str) -> bool {
        self.present_variables.contains(name)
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
        self.aggregate_values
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
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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

        assert!(error.contains("Floating-point quantity ledger amount"));
        assert!(context.ledger_effects().unwrap().quantity.is_empty());
    }
}
