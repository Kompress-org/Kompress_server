use rust_decimal::Decimal;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use steel::rvals::{FromSteelVal, IntoSteelVal, SteelVal};
use thiserror::Error;

use super::money::{IsoMoney, ScriptMoney, SteelValue, parse_decimal_exact};

#[derive(Debug, Error)]
pub enum FunctionError {
    #[error("Script requested undeclared column '{table}.{column}'")]
    UndeclaredColumn { table: String, column: String },
    #[error("Script requested undeclared aggregate '{operation}' on '{table}' via '{anchor}'")]
    UndeclaredAggregate {
        operation: String,
        table: String,
        anchor: String,
    },
}

#[derive(Clone, Debug, Default)]
pub struct SteelContext {
    column_values: HashMap<(String, String), ScriptValue>,
    aggregate_values: HashMap<(String, String, String, String), ScriptValue>,
    present_variables: HashSet<String>,
    target_money_currency: Option<String>,
    quantity_effects: Arc<Mutex<Vec<QuantityEffect>>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QuantityEffectOperation {
    Add,
    Subtract,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QuantityEffect {
    pub operation: QuantityEffectOperation,
    pub target_table: String,
    pub target_column: String,
    pub amount: Decimal,
    pub money_currency: Option<String>,
}

#[derive(Clone, Debug)]
pub enum ScriptValue {
    Plain(String),
    Money(IsoMoney),
}

impl ScriptValue {
    fn into_steel_value(self) -> Result<SteelVal, SteelVal> {
        match self {
            Self::Plain(value) => Ok(SteelVal::StringV(value.into())),
            Self::Money(value) => SteelValue::new(value)
                .into_steelval()
                .map_err(|error| SteelVal::StringV(error.to_string().into())),
        }
    }
}

impl SteelContext {
    pub fn new(
        column_values: HashMap<(String, String), ScriptValue>,
        aggregate_values: HashMap<(String, String, String, String), ScriptValue>,
        present_variables: HashSet<String>,
        target_money_currency: Option<String>,
    ) -> Self {
        Self {
            column_values,
            aggregate_values,
            present_variables,
            target_money_currency,
            quantity_effects: Arc::new(Mutex::new(Vec::new())),
        }
    }

    pub fn record_quantity_effect(
        &self,
        operation: QuantityEffectOperation,
        target_table: String,
        target_column: String,
        value: &SteelVal,
    ) -> Result<(), String> {
        let (amount, money_currency) = if let Ok(money) = ScriptMoney::from_steelval(value) {
            (
                *money.inner().amount(),
                Some(money.inner().currency().iso_alpha_code.to_string()),
            )
        } else {
            let value = match value {
                SteelVal::StringV(value) => value.to_string(),
                SteelVal::IntV(value) => value.to_string(),
                SteelVal::NumV(value) => value.to_string(),
                _ => return Err("Quantity ledger amount must be numeric or money".to_string()),
            };
            (
                parse_decimal_exact(&value)
                    .map_err(|_| format!("Invalid quantity ledger amount: {value}"))?,
                None,
            )
        };
        if amount <= Decimal::ZERO {
            return Err("Quantity ledger amount must be greater than zero".to_string());
        }
        self.quantity_effects
            .lock()
            .map_err(|_| "Quantity ledger effect state is unavailable".to_string())?
            .push(QuantityEffect {
                operation,
                target_table,
                target_column,
                amount,
                money_currency,
            });
        Ok(())
    }

    pub fn quantity_effects(&self) -> Result<Vec<QuantityEffect>, String> {
        self.quantity_effects
            .lock()
            .map(|effects| effects.clone())
            .map_err(|_| "Quantity ledger effect state is unavailable".to_string())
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
        operation: &str,
        table: &str,
        column: &str,
        anchor: &str,
    ) -> Result<SteelVal, SteelVal> {
        let value = self
            .aggregate_value(operation, table, column, anchor)
            .map_err(|error| SteelVal::StringV(error.to_string().into()))?;
        if matches!(operation, "any" | "all") {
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
        self.aggregate_value("count_rows", table, "", anchor)
            .map_err(|error| SteelVal::StringV(error.to_string().into()))?
            .into_steel_value()
    }

    pub fn steel_related_exists(&self, table: &str, anchor: &str) -> Result<SteelVal, SteelVal> {
        let value = self
            .aggregate_value("exists", table, "", anchor)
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
        operation: &str,
        table: &str,
        column: &str,
        anchor: &str,
    ) -> Result<ScriptValue, FunctionError> {
        self.aggregate_values
            .get(&(
                operation.to_string(),
                table.to_string(),
                column.to_string(),
                anchor.to_string(),
            ))
            .cloned()
            .ok_or_else(|| FunctionError::UndeclaredAggregate {
                operation: operation.to_string(),
                table: table.to_string(),
                anchor: anchor.to_string(),
            })
    }
}
