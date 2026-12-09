//! Typed posting template definitions. Storage strings are parsed here once;
//! evaluation and application only see these types.

use std::collections::BTreeSet;

use common::field_type::FieldType;
use common::proto::kompress::posting_templates as api;
use rust_decimal::Decimal;
use tonic::{Code, Status};

use crate::column_types::money::format_decimal;
use crate::modules::accounting::posting::{AccountNumber, AccountSide};

use super::script::AmountScript;

const MAX_INPUT_KEY_LENGTH: usize = 64;
const MAX_LABEL_LENGTH: usize = 2048;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum InputKind {
    Money,
    Decimal,
    Text,
    Date,
    Account,
    Record,
}

impl InputKind {
    pub(super) const STORED: &'static [&'static str] =
        &["money", "decimal", "text", "date", "account", "record"];

    pub(super) fn parse(value: &str) -> Result<Self, Status> {
        match value {
            "money" => Ok(Self::Money),
            "decimal" => Ok(Self::Decimal),
            "text" => Ok(Self::Text),
            "date" => Ok(Self::Date),
            "account" => Ok(Self::Account),
            "record" => Ok(Self::Record),
            _ => Err(crate::i18n::status_args(
                Code::InvalidArgument,
                "server-template-12f76262bcc7",
                &[("v0", value.to_string())],
            )),
        }
    }

    pub(super) fn to_proto(self) -> api::PostingTemplateInputKind {
        match self {
            Self::Money => api::PostingTemplateInputKind::Money,
            Self::Decimal => api::PostingTemplateInputKind::Decimal,
            Self::Text => api::PostingTemplateInputKind::Text,
            Self::Date => api::PostingTemplateInputKind::Date,
            Self::Account => api::PostingTemplateInputKind::Account,
            Self::Record => api::PostingTemplateInputKind::Record,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum AmountKind {
    Input,
    Rate,
    Rest,
    Script,
}

impl AmountKind {
    pub(super) const STORED: &'static [&'static str] = &["input", "rate", "rest", "script"];

    pub(super) fn parse(value: &str) -> Result<Self, Status> {
        match value {
            "input" => Ok(Self::Input),
            "rate" => Ok(Self::Rate),
            "rest" => Ok(Self::Rest),
            "script" => Ok(Self::Script),
            _ => Err(crate::i18n::status_args(
                Code::InvalidArgument,
                "server-template-5e2b8a91c4d7",
                &[("v0", value.to_string())],
            )),
        }
    }

    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Input => "input",
            Self::Rate => "rate",
            Self::Rest => "rest",
            Self::Script => "script",
        }
    }

    /// The amount columns this kind fills, in the order they are named to the
    /// user. No other amount column may be set.
    pub(super) fn fields(self) -> &'static [&'static str] {
        match self {
            Self::Input => &["amount_input"],
            Self::Rate => &["amount_input", "amount_rate"],
            Self::Rest => &[],
            Self::Script => &["amount_script"],
        }
    }
}

pub(super) fn parse_side(value: &str) -> Result<AccountSide, Status> {
    value.parse::<AccountSide>().map_err(|_| {
        crate::i18n::status_args(
            Code::InvalidArgument,
            "server-template-9a3f81b4ae35",
            &[("v0", value.to_string())],
        )
    })
}

pub(super) fn side_to_proto(side: AccountSide) -> api::PostingSide {
    match side {
        AccountSide::Debit => api::PostingSide::Debit,
        AccountSide::Credit => api::PostingSide::Credit,
    }
}

/// Input names are referenced from amount scripts as `$key`, so they are kept
/// to identifier characters.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) struct InputKey(String);

impl InputKey {
    pub(super) fn parse(value: &str) -> Result<Self, Status> {
        let valid = !value.is_empty()
            && value.len() <= MAX_INPUT_KEY_LENGTH
            && value.starts_with(|c: char| c.is_ascii_lowercase())
            && value
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
        if valid {
            Ok(Self(value.to_string()))
        } else {
            Err(crate::i18n::status_args(
                Code::InvalidArgument,
                "server-template-91ecd97aa21a",
                &[("v0", value.to_string())],
            ))
        }
    }

    pub(super) fn as_str(&self) -> &str {
        &self.0
    }
}

/// A column of the template's accounting table.
#[derive(Clone, Debug)]
pub(super) struct TargetColumn {
    pub id: i64,
    pub physical: String,
    pub public_name: String,
    pub linked_table: Option<i64>,
    pub field_type: FieldType,
    pub currency: Option<String>,
}

/// The accounting table the template writes to, with the columns that its
/// accounting binding reserves.
#[derive(Clone, Debug)]
pub(super) struct TargetTable {
    pub id: i64,
    pub name: String,
    pub currency: String,
    pub document_column: String,
    pub date_column: String,
    pub account_column: String,
    pub debit_column: String,
    pub credit_column: String,
    pub columns: Vec<TargetColumn>,
}

impl TargetTable {
    pub(super) fn column(&self, id: i64) -> Result<&TargetColumn, Status> {
        self.columns
            .iter()
            .find(|column| column.id == id)
            .ok_or_else(|| {
                crate::i18n::status_args(
                    Code::InvalidArgument,
                    "server-template-9191973898d5",
                    &[("v0", id.to_string()), ("v1", self.name.clone())],
                )
            })
    }

    fn is_bound(&self, column: &TargetColumn) -> bool {
        [
            &self.document_column,
            &self.date_column,
            &self.account_column,
            &self.debit_column,
            &self.credit_column,
        ]
        .into_iter()
        .any(|bound| *bound == column.physical)
    }
}

#[derive(Clone, Debug)]
pub(super) struct InputDef {
    pub key: InputKey,
    pub label: String,
    pub kind: InputKind,
    pub required: bool,
    pub target_column: Option<TargetColumn>,
}

#[derive(Clone, Debug)]
pub(super) enum LineAccount {
    Fixed(AccountNumber),
    Input(InputKey),
}

/// The simple kinds carry the script they stand for, so every amount is
/// computed by the same money builtins and rounding.
#[derive(Clone, Debug)]
pub(super) enum LineAmount {
    /// A money input as entered.
    Input { key: InputKey, script: AmountScript },
    /// A money input times a fixed rate.
    Rate {
        key: InputKey,
        rate: Decimal,
        script: AmountScript,
    },
    Script(AmountScript),
    /// The amount that makes the generated rows balance.
    Balance,
}

impl LineAmount {
    pub(super) fn input(key: InputKey) -> Result<Self, Status> {
        let script = AmountScript::stored(&format!("${}", key.as_str()))?;
        Ok(Self::Input { key, script })
    }

    pub(super) fn rate(key: InputKey, rate: Decimal) -> Result<Self, Status> {
        let script = AmountScript::stored(&format!(
            "(money-mul ${} (decimal \"{}\"))",
            key.as_str(),
            format_decimal(&rate)
        ))?;
        Ok(Self::Rate { key, rate, script })
    }

    pub(super) fn script(&self) -> Option<&AmountScript> {
        match self {
            Self::Input { script, .. } | Self::Rate { script, .. } | Self::Script(script) => {
                Some(script)
            }
            Self::Balance => None,
        }
    }

    /// The money input that a simple kind multiplies, if any.
    fn money_input(&self) -> Option<&InputKey> {
        match self {
            Self::Input { key, .. } | Self::Rate { key, .. } => Some(key),
            Self::Script(_) | Self::Balance => None,
        }
    }
}

#[derive(Clone, Debug)]
pub(super) struct LineDef {
    pub id: i64,
    pub account: LineAccount,
    pub side: AccountSide,
    pub amount: LineAmount,
    pub when: Option<InputKey>,
}

/// A fixed column value, for every row or only for one line's row.
#[derive(Clone, Debug)]
pub(super) struct ConstantValue {
    pub line: Option<i64>,
    pub column: TargetColumn,
    pub value: String,
}

#[derive(Clone, Debug)]
pub(super) struct Template {
    pub id: i64,
    pub version: i64,
    pub name: String,
    pub active: bool,
    pub target: TargetTable,
    pub inputs: Vec<InputDef>,
    pub lines: Vec<LineDef>,
    pub values: Vec<ConstantValue>,
}

impl Template {
    pub(super) fn input(&self, key: &InputKey) -> Option<&InputDef> {
        self.inputs.iter().find(|input| &input.key == key)
    }

    /// Rules that every saved state must satisfy, including a template that is
    /// still being assembled.
    pub(super) fn validate_structure(&self) -> Result<(), Status> {
        validate_label(&self.name)?;
        let mut keys = BTreeSet::new();
        for input in &self.inputs {
            validate_label(&input.label)?;
            if !keys.insert(&input.key) {
                return Err(crate::i18n::status_args(
                    Code::AlreadyExists,
                    "server-template-3bbd0faa56e0",
                    &[("v0", input.key.as_str().to_string())],
                ));
            }
            match (&input.target_column, input.kind) {
                (Some(column), _) if self.target.is_bound(column) => {
                    return Err(crate::i18n::status_args(
                        Code::InvalidArgument,
                        "server-template-a3eb9dc0086b",
                        &[("v0", column.public_name.clone())],
                    ));
                }
                (None, InputKind::Record) => {
                    return Err(crate::i18n::status_args(
                        Code::InvalidArgument,
                        "server-template-9af63538989a",
                        &[("v0", input.key.as_str().to_string())],
                    ));
                }
                (Some(column), InputKind::Record) if column.linked_table.is_none() => {
                    return Err(crate::i18n::status_args(
                        Code::InvalidArgument,
                        "server-template-d216f519726a",
                        &[("v0", input.key.as_str().to_string())],
                    ));
                }
                _ => {}
            }
        }
        let mut line_ids = BTreeSet::new();
        for line in &self.lines {
            line_ids.insert(line.id);
            if let LineAccount::Input(key) = &line.account {
                match self.input(key) {
                    Some(input) if input.kind == InputKind::Account => {}
                    Some(_) => {
                        return Err(crate::i18n::status_args(
                            Code::InvalidArgument,
                            "server-template-6c3abff47986",
                            &[("v0", key.as_str().to_string())],
                        ));
                    }
                    None => return Err(undeclared(key.as_str())),
                }
            }
            if let Some(key) = &line.when {
                if self.input(key).is_none() {
                    return Err(undeclared(key.as_str()));
                }
            }
            if let Some(script) = line.amount.script() {
                for key in script.inputs() {
                    if self.input(key).is_none() {
                        return Err(undeclared(key.as_str()));
                    }
                }
            }
            if let Some(key) = line.amount.money_input() {
                if self.input(key).is_some_and(|input| input.kind != InputKind::Money) {
                    return Err(crate::i18n::status_args(
                        Code::InvalidArgument,
                        "server-template-8d41f7b2e960",
                        &[("v0", key.as_str().to_string())],
                    ));
                }
            }
        }
        // A column takes its value from one place per row: an input for all
        // rows, a constant for all rows, or a constant for one line.
        let shared_columns = self
            .inputs
            .iter()
            .filter_map(|input| input.target_column.as_ref())
            .chain(
                self.values
                    .iter()
                    .filter(|value| value.line.is_none())
                    .map(|value| &value.column),
            );
        let mut shared = BTreeSet::new();
        for column in shared_columns {
            if !shared.insert(column.id) {
                return Err(duplicate_column(column));
            }
        }
        let mut per_line = BTreeSet::new();
        for value in &self.values {
            if self.target.is_bound(&value.column) {
                return Err(crate::i18n::status_args(
                    Code::InvalidArgument,
                    "server-template-a3eb9dc0086b",
                    &[("v0", value.column.public_name.clone())],
                ));
            }
            let Some(line) = value.line else { continue };
            if !line_ids.contains(&line) {
                return Err(crate::i18n::status(
                    Code::InvalidArgument,
                    "server-6bc33cf62df2",
                ));
            }
            if shared.contains(&value.column.id) || !per_line.insert((line, value.column.id)) {
                return Err(duplicate_column(&value.column));
            }
        }
        Ok(())
    }

    /// Additional rules for a template that can be applied.
    pub(super) fn validate_complete(&self) -> Result<(), Status> {
        self.validate_structure()?;
        let has = |side| self.lines.iter().any(|line| line.side == side);
        if !has(AccountSide::Debit) || !has(AccountSide::Credit) {
            return Err(crate::i18n::status(
                Code::FailedPrecondition,
                "server-b5855d672326",
            ));
        }
        let balancing = self
            .lines
            .iter()
            .filter(|line| matches!(line.amount, LineAmount::Balance))
            .collect::<Vec<_>>();
        if balancing.len() > 1 {
            return Err(crate::i18n::status(
                Code::FailedPrecondition,
                "server-19978729127e",
            ));
        }
        if balancing.iter().any(|line| line.when.is_some()) {
            return Err(crate::i18n::status(
                Code::FailedPrecondition,
                "server-81e0e88cf409",
            ));
        }
        Ok(())
    }
}

fn validate_label(label: &str) -> Result<(), Status> {
    if label.trim().is_empty()
        || label.len() > MAX_LABEL_LENGTH
        || label.chars().any(char::is_control)
    {
        return Err(crate::i18n::status(
            Code::InvalidArgument,
            "server-1803bb86a356",
        ));
    }
    Ok(())
}

fn undeclared(key: &str) -> Status {
    crate::i18n::status_args(
        Code::InvalidArgument,
        "server-template-9ad3706b3f79",
        &[("v0", key.to_string())],
    )
}

fn duplicate_column(column: &TargetColumn) -> Status {
    crate::i18n::status_args(
        Code::InvalidArgument,
        "server-template-b9f90617907f",
        &[("v0", column.public_name.clone())],
    )
}
