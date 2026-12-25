//! Template + filled-in values -> balanced posting rows. No storage access.

use std::collections::{BTreeMap, HashMap};

use jiff::civil::Date;
use rust_decimal::Decimal;
use tonic::{Code, Status};

use crate::catalog::shared::cell::Cell;
use crate::column_types::money::{
    IsoMoney, format_decimal, money_from_decimal, money_text, parse_decimal_exact,
};
use crate::modules::accounting::posting::{
    AccountNumber, AccountSide, PostingLine, PostingPlan, ValidatedPosting,
};
use crate::steel::ScriptValue;

use super::model::{InputKey, InputKind, LineAccount, TargetColumn, Template};
use super::script::{INPUT_TABLE, ScriptInputs};

#[derive(Clone, Debug)]
pub(super) enum InputValue {
    Money(IsoMoney),
    Decimal(Decimal),
    Text(String),
    Date(Date),
    Account(AccountNumber),
    Record(i64),
}

impl InputValue {
    fn parse(kind: InputKind, raw: &str, currency: &str, key: &InputKey) -> Result<Self, Status> {
        let invalid = || {
            crate::i18n::status_args(
                Code::InvalidArgument,
                "server-template-565c60409f6a",
                &[("v0", raw.to_string()), ("v1", key.as_str().to_string())],
            )
        };
        Ok(match kind {
            InputKind::Money => Self::Money(
                parse_decimal_exact(raw)
                    .and_then(|amount| money_from_decimal(amount, currency))
                    .map_err(|_| invalid())?,
            ),
            InputKind::Decimal => Self::Decimal(parse_decimal_exact(raw).map_err(|_| invalid())?),
            InputKind::Text => {
                if raw.chars().any(char::is_control) {
                    return Err(invalid());
                }
                Self::Text(raw.to_string())
            }
            InputKind::Date => Self::Date(raw.parse().map_err(|_| invalid())?),
            InputKind::Account => Self::Account(AccountNumber::parse(raw).map_err(|_| invalid())?),
            InputKind::Record => Self::Record(
                raw.parse::<i64>()
                    .ok()
                    .filter(|id| *id > 0)
                    .ok_or_else(invalid)?,
            ),
        })
    }

    /// The value as stored in a target column.
    fn column_text(&self) -> String {
        match self {
            Self::Money(money) => money_text(&money),
            Self::Decimal(value) => format_decimal(&value),
            Self::Text(value) => value.clone(),
            Self::Date(value) => value.to_string(),
            Self::Account(path) => path.to_string(),
            Self::Record(id) => id.to_string(),
        }
    }

    fn script_value(&self) -> ScriptValue {
        match self {
            Self::Money(money) => ScriptValue::Money(*money),
            Self::Decimal(value) => ScriptValue::Decimal(*value),
            Self::Record(id) => ScriptValue::Decimal(Decimal::from(*id)),
            other => ScriptValue::Text(other.column_text()),
        }
    }
}

/// What the accountant fills in when applying a template.
#[derive(Clone, Debug)]
pub(super) struct Filled {
    pub document: String,
    pub date: Date,
    pub inputs: BTreeMap<InputKey, InputValue>,
}

impl Filled {
    pub(super) fn parse(
        template: &Template,
        document: &str,
        date: &str,
        raw: &HashMap<String, String>,
    ) -> Result<Self, Status> {
        let document = document.trim();
        if document.is_empty() || document.chars().any(char::is_control) {
            return Err(crate::i18n::status(
                Code::InvalidArgument,
                "server-2f5a4635d227",
            ));
        }
        let date = date.trim().parse::<Date>().map_err(|_| {
            crate::i18n::status_args(
                Code::InvalidArgument,
                "server-template-78409ae256a9",
                &[("v0", date.to_string())],
            )
        })?;
        for key in raw.keys() {
            if !template
                .inputs
                .iter()
                .any(|input| input.key.as_str() == key)
            {
                return Err(crate::i18n::status_args(
                    Code::InvalidArgument,
                    "server-template-9ad3706b3f79",
                    &[("v0", key.clone())],
                ));
            }
        }
        let mut inputs = BTreeMap::new();
        for input in &template.inputs {
            let raw = raw
                .get(input.key.as_str())
                .map(|value| value.trim())
                .filter(|value| !value.is_empty());
            match raw {
                Some(raw) => {
                    inputs.insert(
                        input.key.clone(),
                        InputValue::parse(input.kind, raw, &template.target.currency, &input.key)?,
                    );
                }
                None if input.required => return Err(missing(&input.key)),
                None => {}
            }
        }
        Ok(Self {
            document: document.to_string(),
            date,
            inputs,
        })
    }

    fn script_inputs(&self) -> ScriptInputs {
        self.inputs
            .iter()
            .map(|(key, value)| {
                (
                    (INPUT_TABLE.to_string(), key.as_str().to_string()),
                    value.script_value(),
                )
            })
            .collect()
    }
}

fn missing(key: &InputKey) -> Status {
    crate::i18n::status_args(
        Code::InvalidArgument,
        "server-template-e632aceef84d",
        &[("v0", key.as_str().to_string())],
    )
}

#[derive(Clone, Debug)]
pub(super) struct GeneratedRow {
    pub line_id: i64,
    pub line: PostingLine,
    /// Columns other than the accounting binding, with their values.
    pub values: Vec<(TargetColumn, Cell)>,
}

#[derive(Clone, Debug)]
pub(super) struct Generated {
    pub rows: Vec<GeneratedRow>,
    pub posting: ValidatedPosting,
}

enum Pending {
    Ready(IsoMoney),
    Balance,
}

pub(super) async fn generate(template: &Template, filled: &Filled) -> Result<Generated, Status> {
    generate_with_signs(template, filled, Negative::Reject).await
}

#[derive(Clone, Copy)]
pub(super) enum Negative {
    Reject,
    ReverseSide,
}

pub(super) async fn generate_with_signs(
    template: &Template,
    filled: &Filled,
    negative: Negative,
) -> Result<Generated, Status> {
    let currency = template.target.currency.as_str();
    let script_inputs = filled.script_inputs();
    let mut pending = Vec::new();
    for line in &template.lines {
        if line
            .when
            .as_ref()
            .is_some_and(|key| !filled.inputs.contains_key(key))
        {
            continue;
        }
        let account = match &line.account {
            LineAccount::Fixed(path) => path.clone(),
            LineAccount::Input(key) => match filled.inputs.get(key) {
                Some(InputValue::Account(path)) => path.clone(),
                Some(_) => {
                    return Err(crate::error::internal(
                        "Account input holds a non-account value",
                    ));
                }
                None => return Err(missing(key)),
            },
        };
        let amount = match line.amount.script() {
            Some(script) => {
                if let Some(key) = script
                    .inputs()
                    .find(|key| !filled.inputs.contains_key(*key))
                {
                    return Err(missing(key));
                }
                Pending::Ready(script.evaluate(&script_inputs, currency).await?)
            }
            None => Pending::Balance,
        };
        pending.push((line, account, amount));
    }

    let zero = money_from_decimal(Decimal::ZERO, currency).map_err(crate::error::internal)?;
    let (mut debit, mut credit) = (zero, zero);
    for (line, _, amount) in &pending {
        if let Pending::Ready(money) = amount {
            match line.side {
                AccountSide::Debit => {
                    debit = debit.add(*money).map_err(crate::error::money)?
                }
                AccountSide::Credit => {
                    credit = credit.add(*money).map_err(crate::error::money)?
                }
            }
        }
    }

    let mut rows = Vec::new();
    for (line, account, amount) in pending {
        let money = match amount {
            Pending::Ready(money) => money,
            Pending::Balance => match line.side {
                AccountSide::Debit => credit.sub(debit),
                AccountSide::Credit => debit.sub(credit),
            }
            .map_err(crate::error::money)?,
        };
        // A zero row moves nothing, for example VAT on an exempt supply.
        if money.is_zero() {
            continue;
        }
        let (side, money) = if matches!(negative, Negative::ReverseSide)
            && money.amount().is_sign_negative()
        {
            let side = match line.side {
                AccountSide::Debit => AccountSide::Credit,
                AccountSide::Credit => AccountSide::Debit,
            };
            (side, IsoMoney::from_decimal(money.amount().abs(), money.currency()))
        } else {
            (line.side, money)
        };
        let posting_line = match side {
            AccountSide::Debit => PostingLine::debit(account, money, String::new()),
            AccountSide::Credit => PostingLine::credit(account, money, String::new()),
        }
        .map_err(Status::invalid_argument)?;
        rows.push(GeneratedRow {
            line_id: line.id,
            line: posting_line,
            values: row_values(template, filled, line.id)?,
        });
    }

    let posting = PostingPlan::new(rows.iter().map(|row| row.line.clone()).collect())
        .validate()?;
    if !posting
        .balance()
        .map_err(crate::error::money)?
        .is_zero()
    {
        return Err(crate::i18n::status_args(
            Code::InvalidArgument,
            "server-template-2428dbe2b787",
            &[
                ("v0", money_text(&posting.total_debit())),
                ("v1", money_text(&posting.total_credit())),
            ],
        ));
    }
    Ok(Generated { rows, posting })
}

/// Runs every amount script once with sample values, so a script that fails or
/// returns something other than money is rejected when it is saved rather than
/// when an accountant applies the template.
pub(super) async fn check_scripts(template: &Template) -> Result<(), Status> {
    let currency = template.target.currency.as_str();
    let inputs = template
        .inputs
        .iter()
        .map(|input| {
            let sample = match input.kind {
                InputKind::Money => "100",
                InputKind::Decimal | InputKind::Account | InputKind::Record => "1",
                InputKind::Text => "text",
                InputKind::Date => "2000-01-01",
            };
            let value = InputValue::parse(input.kind, sample, currency, &input.key)?;
            Ok((
                (INPUT_TABLE.to_string(), input.key.as_str().to_string()),
                value.script_value(),
            ))
        })
        .collect::<Result<ScriptInputs, Status>>()?;
    for line in &template.lines {
        if let Some(script) = line.amount.script() {
            script.evaluate(&inputs, currency).await?;
        }
    }
    Ok(())
}

/// Inputs and fixed values are written as text; each is read as the value its
/// column holds.
fn row_values(
    template: &Template,
    filled: &Filled,
    line_id: i64,
) -> Result<Vec<(TargetColumn, Cell)>, Status> {
    let inputs = template.inputs.iter().filter_map(|input| {
        let column = input.target_column.as_ref()?;
        let value = filled.inputs.get(&input.key)?;
        Some((column, value.column_text()))
    });
    let constants = template
        .values
        .iter()
        .filter(|value| value.line.is_none_or(|line| line == line_id))
        .map(|value| (&value.column, value.value.clone()));
    inputs
        .chain(constants)
        .map(|(column, text)| {
            let value = Cell::parse(
                &text,
                &column.field_type,
                column.currency.as_deref(),
                &column.public_name,
            )?;
            Ok((column.clone(), value))
        })
        .collect()
}
