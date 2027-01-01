//! Opens a new financial year from carry-forward lines.
//!
//! A transfer reads one predecessor year (none for a first year). Each of its
//! lines is a small query over that year's account balances: conditions pick
//! the accounts, the line takes all, a percent, a fixed amount or the rest of
//! them, and says which account of the new year receives it. A manual line
//! carries a typed amount without conditions. Every line produces allocations:
//! which part of which predecessor account went to which account, and every check
//! reads those allocations. They are stored when the predecessor year closes
//! and the new year opens from them. Checks never stop a year from opening;
//! they are reported.

use crate::modules::accounting::AccountNumber;
use crate::modules::accounting::periods::PeriodStatus;
use common::field_type::AccountingField;
use std::collections::{BTreeMap, BTreeSet};
use std::str::FromStr;

use common::proto::kompress::accounting::{
    CarryForwardAllocation, CarryForwardProblem, CarryForwardProblemKind, CarryForwardSource,
    CarryForwardSourceAccount, ListCarryForwardRequest, ListCarryForwardResponse,
    OpeningBalanceStatus,
};
use rust_decimal::Decimal;
use sqlx::{Decode, PgPool, Postgres, Transaction};
use strum::VariantNames;
use tonic::Status;
use uuid::Uuid;
use jiff_sqlx::ToSqlx;

use crate::modules::accounting::periods::balance_carry_forward::{
    DenominationBalanceKey, PeriodContext, account_balances,
    account_denomination_balances, ensure_target_is_mutable,
    external_account, internal_commit, internal_start, load_account_denomination_currencies,
    load_period_context, lock_carry_forward_rules, parsed_number, row_error, validate_period_id,
    zero_money,
};
use crate::capabilities::contracts::{RowContext, RowMutation, RowPhase};
use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::row_data::PhysicalRow;
use crate::column_types::money::{
    IsoMoney, format_decimal, money_from_decimal, money_share, money_to_proto, quantity_share,
    round_money,
};
use crate::column_types::stored_decimal;
use crate::modules::accounting::account_values::StatementClass;
use crate::modules::accounting::relations::resolve_accounting_relations_for_schema_id;
use common::proto::kompress::table_definition::MoneyRounding;

pub(crate) const TRANSFERS: &str = "carryovers";
pub(crate) const LINES: &str = "carryover_lines";
pub(crate) const CONDITIONS: &str = "carryover_conditions";
/// Written by the server only.
pub(crate) const ALLOCATIONS: &str = "carryover_allocations";
/// Tables the accountant edits.
pub(crate) const TABLES: [&str; 3] = [TRANSFERS, LINES, CONDITIONS];


const TAKES: [&str; 4] = ["all", "percent", "fixed", "rest"];
const TARGET_MODES: [&str; 3] = ["fixed", "same", "rewrite"];
const ATTRIBUTES: [&str; 4] = ["account", "class", "side", "currency"];

/// Values of the logical column types of the carry-forward tables.
pub(crate) fn enum_values(kind: AccountingField) -> Option<&'static [&'static str]> {
    match kind {
        AccountingField::CarryForwardLineKind => Some(LineKind::VARIANTS),
        AccountingField::CarryForwardGroupBy => Some(GroupBy::VARIANTS),
        AccountingField::CarryForwardTake => Some(&TAKES),
        AccountingField::CarryForwardWhen => Some(When::VARIANTS),
        AccountingField::CarryForwardTargetMode => Some(&TARGET_MODES),
        AccountingField::CarryForwardAttribute => Some(&ATTRIBUTES),
        AccountingField::CarryForwardOperator => Some(Operator::VARIANTS),
        AccountingField::Account
        | AccountingField::Accounting
        | AccountingField::AccountGroup
        | AccountingField::BalanceSide
        | AccountingField::StatementClass
        | AccountingField::AccountCurrency
        | AccountingField::RevaluationMode
        | AccountingField::RevaluationAdjustment
        | AccountingField::RevaluationGain
        | AccountingField::RevaluationLoss
        | AccountingField::RevaluationPolicy
        | AccountingField::RevaluationSource
        | AccountingField::RevaluationPeriod
        | AccountingField::PaymentMethod
        | AccountingField::TableRef
        | AccountingField::ColumnRef
        | AccountingField::InventoryAccountRef
        | AccountingField::InventoryAccountingEffect
        | AccountingField::InventoryRecognitionTrigger => None,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, strum::EnumString, strum::VariantNames)]
enum LineKind {
    #[strum(serialize = "query")]
    Query,
    #[strum(serialize = "manual")]
    Manual,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, strum::EnumString, strum::IntoStaticStr)]
enum Side {
    #[strum(serialize = "debit")]
    Debit,
    #[strum(serialize = "credit")]
    Credit,
}

/// One predecessor account and what is posted directly to it.
#[derive(Clone, Debug, PartialEq)]
struct Record {
    account: AccountNumber,
    /// In the predecessor's currency.
    amount: IsoMoney,
    /// The amount in this profile's currency.
    converted: IsoMoney,
    /// Currency the account is kept in.
    denomination: String,
    /// Foreign quantity; zero for an account kept in the predecessor's currency.
    quantity: IsoMoney,
    class: Option<StatementClass>,
}

impl Record {
    fn side(&self) -> Option<Side> {
        if self.amount.is_positive() {
            Some(Side::Debit)
        } else if self.amount.is_negative() {
            Some(Side::Credit)
        } else {
            None
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, strum::EnumString, strum::VariantNames)]
enum Operator {
    #[strum(serialize = "is")]
    Is,
    /// The account or any of its subaccounts.
    #[strum(serialize = "under")]
    Under,
    /// Excludes; for an account, also its subaccounts.
    #[strum(serialize = "not")]
    Not,
}

/// What a condition compares; the variant is the attribute.
#[derive(Clone, Debug, PartialEq)]
enum Test {
    Account(AccountNumber),
    Class(StatementClass),
    Side(Side),
    Currency(String),
}

impl Test {
    fn attribute(&self) -> usize {
        match self {
            Self::Account(_) => 0,
            Self::Class(_) => 1,
            Self::Side(_) => 2,
            Self::Currency(_) => 3,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
struct Condition {
    operator: Operator,
    test: Test,
}

impl Condition {
    fn holds(&self, record: &Record) -> bool {
        match &self.test {
            Test::Account(path) if self.operator == Operator::Is => record.account == *path,
            Test::Account(path) => record.account.is_under(path),
            Test::Class(class) => record.class == Some(*class),
            Test::Side(side) => record.side() == Some(*side),
            Test::Currency(currency) => record.denomination == *currency,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, strum::EnumString, strum::VariantNames)]
enum GroupBy {
    /// One sum of every matched account.
    #[strum(serialize = "total")]
    Total,
    /// Each matched account on its own.
    #[strum(serialize = "account")]
    Account,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Take {
    All,
    Percent(Decimal),
    /// A part in this profile's currency, taken with the value's sign.
    Fixed(IsoMoney),
    /// What the other lines leave of each account, including rounding.
    Rest,
}

/// Condition on the sign of what a group holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq, strum::EnumString, strum::VariantNames)]
enum When {
    #[strum(serialize = "any")]
    Any,
    #[strum(serialize = "positive")]
    Positive,
    #[strum(serialize = "negative")]
    Negative,
}

impl When {
    fn accepts(self, total: IsoMoney) -> bool {
        match self {
            Self::Any => true,
            Self::Positive => total.is_positive(),
            Self::Negative => total.is_negative(),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
enum Target {
    Fixed(AccountNumber),
    /// The account with the same path.
    Same,
    /// The path with its old prefix replaced; only accounts under it are read.
    Rewrite {
        from: AccountNumber,
        to: AccountNumber,
    },
}

/// Accounts a line reads and the account each lands on.
#[derive(Clone, Debug, PartialEq)]
struct Group {
    records: Vec<usize>,
    target: AccountNumber,
}

/// What a line reads from the predecessor year. Each kind of line answers this
/// its own way; shares, checks and storage are the same for every kind.
trait Reader {
    fn groups(&self, records: &[Record]) -> Result<Vec<Group>, Status>;
    /// How precisely the line names `record`; the most precise rest line takes it.
    fn precision(&self, record: &Record) -> usize;
}

#[derive(Clone, Debug, PartialEq)]
struct Query {
    conditions: Vec<Condition>,
    group_by: GroupBy,
    target: Target,
}

impl Query {
    /// Conditions on one attribute are alternatives, conditions on different
    /// attributes all apply, and `not` excludes.
    fn matches(&self, record: &Record) -> bool {
        (0..4).all(|attribute| {
            let on = |condition: &&Condition| condition.test.attribute() == attribute;
            let mut wanted = self
                .conditions
                .iter()
                .filter(on)
                .filter(|condition| condition.operator != Operator::Not)
                .peekable();
            let wanted = wanted.peek().is_none() || wanted.any(|condition| condition.holds(record));
            wanted
                && !self
                    .conditions
                    .iter()
                    .filter(on)
                    .any(|condition| condition.operator == Operator::Not && condition.holds(record))
        })
    }

    fn target_of(&self, record: &Record) -> Result<Option<AccountNumber>, Status> {
        match &self.target {
            Target::Fixed(path) => Ok(Some(path.clone())),
            Target::Same => Ok(Some(record.account.clone())),
            Target::Rewrite { from, to } => record
                .account.as_str()
                .strip_prefix(from.as_str())
                .map(|rest| AccountNumber::parse(&format!("{to}{rest}")).map_err(Status::invalid_argument))
                .transpose(),
        }
    }
}

impl Reader for Query {
    fn groups(&self, records: &[Record]) -> Result<Vec<Group>, Status> {
        let mut matched = Vec::new();
        for (index, record) in records.iter().enumerate().filter(|(_, record)| self.matches(record)) {
            if let Some(target) = self.target_of(record)? {
                matched.push((index, target));
            }
        }
        Ok(match self.group_by {
            GroupBy::Account => matched
                .into_iter()
                .map(|(index, target)| Group {
                    records: vec![index],
                    target,
                })
                .collect(),
            GroupBy::Total => {
                let mut group: Option<Group> = None;
                for (index, target) in matched {
                    group
                        .get_or_insert_with(|| Group {
                            records: Vec::new(),
                            target,
                        })
                        .records
                        .push(index);
                }
                group.into_iter().collect()
            }
        })
    }

    fn precision(&self, record: &Record) -> usize {
        let named = self
            .conditions
            .iter()
            .filter(|condition| condition.operator != Operator::Not && condition.holds(record))
            .filter_map(|condition| match &condition.test {
                Test::Account(path) => Some(path.as_str().len()),
                _ => None,
            });
        let rewritten = match &self.target {
            Target::Rewrite { from, .. } => Some(from.as_str().len()),
            _ => None,
        };
        named.chain(rewritten).max().unwrap_or(0)
    }
}

/// Every kind of line that reads the predecessor year.
#[derive(Clone, Debug, PartialEq)]
enum LineReader {
    Query(Query),
}

impl Reader for LineReader {
    fn groups(&self, records: &[Record]) -> Result<Vec<Group>, Status> {
        match self {
            Self::Query(query) => query.groups(records),
        }
    }

    fn precision(&self, record: &Record) -> usize {
        match self {
            Self::Query(query) => query.precision(record),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
enum Body {
    /// Amount entered by the user, already in this profile's currency. The
    /// quantity belongs to a target kept in a foreign currency.
    Typed {
        amount: IsoMoney,
        quantity: Option<IsoMoney>,
        target: AccountNumber,
    },
    Read {
        reader: LineReader,
        take: Take,
        when: When,
    },
    /// Saved before its conditions; it reads nothing until they are added.
    Incomplete,
}

#[derive(Clone, Debug, PartialEq)]
struct Line {
    id: i64,
    label: Option<String>,
    body: Body,
    counter_account: Option<AccountNumber>,
}

#[derive(Clone, Debug)]
struct Transfer {
    id: i64,
    source_period_id: Option<i64>,
    rate: Option<Decimal>,
    rate_reason: Option<String>,
    lines: Vec<Line>,
}

/// Which part of which predecessor account one line carries to one account.
#[derive(Clone, Debug, PartialEq)]
struct Allocation {
    line_id: i64,
    is_counter: bool,
    source: Option<AccountNumber>,
    source_amount: Option<IsoMoney>,
    share: Option<Decimal>,
    target: AccountNumber,
    amount: IsoMoney,
    quantity: Option<IsoMoney>,
}

#[derive(Clone, Debug, PartialEq)]
enum Problem {
    /// Part of an account no line takes, in this profile's currency.
    LeftBehind {
        account: AccountNumber,
        amount: IsoMoney,
        quantity: Option<IsoMoney>,
    },
    /// Lines take more of an account than it holds; `amount` is the excess.
    UsedTwice {
        account: AccountNumber,
        amount: IsoMoney,
        line_ids: Vec<i64>,
    },
    /// Rest lines that name an account equally precisely; none takes it.
    RestConflict {
        account: AccountNumber,
        line_ids: Vec<i64>,
    },
    Unbalanced { difference: IsoMoney },
    MissingTarget {
        line_id: i64,
        target: AccountNumber,
    },
    /// A foreign quantity that lands on an account kept in another currency.
    QuantityNotCarried {
        line_id: i64,
        account: AccountNumber,
        quantity: IsoMoney,
    },
    FixedFromZero {
        line_id: i64,
    },
    MatchesNothing {
        line_id: i64,
    },
}

/// Accounts of the predecessor with what the lines took of them.
#[derive(Clone, Debug, Default)]
struct Evaluation {
    records: Vec<Record>,
    taken: Vec<IsoMoney>,
    taken_quantity: Vec<IsoMoney>,
    /// Fraction of each account the lines took; above one it is used twice.
    taken_share: Vec<Decimal>,
    takers: Vec<Vec<i64>>,
    allocations: Vec<Allocation>,
    problems: Vec<Problem>,
}

/// Statement class of each defined predecessor account.
#[derive(Default)]
struct Classes(BTreeMap<AccountNumber, StatementClass>);

impl Classes {
    fn of(&self, number: &AccountNumber) -> Option<StatementClass> {
        self.0.get(number).copied()
    }
}

/// What the predecessor year holds.
struct SourceData {
    currency: String,
    direct: BTreeMap<AccountNumber, IsoMoney>,
    quantities: BTreeMap<DenominationBalanceKey, IsoMoney>,
    denominations: BTreeMap<AccountNumber, String>,
    classes: Classes,
}

impl SourceData {
    fn empty(currency: &str) -> Self {
        Self {
            currency: currency.to_string(),
            direct: BTreeMap::new(),
            quantities: BTreeMap::new(),
            denominations: BTreeMap::new(),
            classes: Classes::default(),
        }
    }
}

/// Openings a new year receives from all its transfers: book value posted
/// directly to each target account, and foreign quantities by exact account.
#[derive(Default)]
pub(crate) struct YearOpenings {
    pub(crate) book: BTreeMap<AccountNumber, IsoMoney>,
    pub(crate) quantities: BTreeMap<DenominationBalanceKey, IsoMoney>,
}

fn invalid(detail: impl Into<String>) -> Status {
    Status::invalid_argument(detail.into())
}

fn read_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!("Failed to read carry-forward tables: {error}"))
}

#[derive(Debug)]
struct StoredValue<T>(Result<T, sqlx::error::BoxDynError>);

type OptionalStoredAmount = StoredValue<Option<stored_decimal::StoredDecimal>>;

impl<'r, T: Decode<'r, Postgres>> Decode<'r, Postgres> for StoredValue<T> {
    fn decode(value: sqlx::postgres::PgValueRef<'r>) -> Result<Self, sqlx::error::BoxDynError> {
        Ok(Self(T::decode(value)))
    }
}

impl<T> StoredValue<T> {
    fn read(self, column: &str) -> Result<T, sqlx::Error> {
        self.0.map_err(|source| sqlx::Error::ColumnDecode {
            index: format!("{column:?}"),
            source,
        })
    }
}

fn stored_amount_read_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!("Failed to read stored money: {error}"))
}

fn write_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!(
        "Failed to store carry-forward allocations: {error}"
    ))
}

fn add(total: &mut IsoMoney, amount: IsoMoney) -> Result<(), Status> {
    *total =
        (*total).add(amount).map_err(crate::error::money)?;
    Ok(())
}

/// An amount the accountant typed on a line, in `currency`. It must already
/// be a whole number of the currency's minor units: it is carried as entered.
fn typed_money(line_id: i64, amount: Decimal, currency: &str) -> Result<IsoMoney, Status> {
    let money = money_from_decimal(amount, currency).map_err(invalid)?;
    if round_money(money, MoneyRounding::HalfUp) != money {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-196329b704e9",
            &[
                ("v0", format!("{}", line_id)),
                ("v1", format!("{}", format_decimal(&amount))),
                ("v2", format!("{}", currency)),
            ],
        ));
    }
    Ok(money)
}

fn present(text: Option<String>) -> Option<String> {
    text.filter(|value| !value.trim().is_empty())
}

fn parse_choice<T: FromStr + VariantNames>(
    id: i64,
    column: &str,
    value: &str,
) -> Result<T, Status> {
    value.parse().map_err(|_| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-54765ceb60d2",
            &[
                ("v0", format!("{}", id)),
                ("v1", format!("{}", column)),
                ("v2", format!("{}", value)),
                ("v3", T::VARIANTS.join(", ")),
            ],
        )
    })
}

fn parse_take(
    id: i64,
    take: &str,
    amount: Option<Decimal>,
    currency: &str,
) -> Result<Take, Status> {
    let refuse = |what: &str| crate::i18n::status_args(
        tonic::Code::InvalidArgument,
        "server-template-8a7acabc0f46",
        &[
            ("v0", format!("{}", id)),
            ("detail1", format!("{}", what)),
        ],
    );
    match (take, amount) {
        ("all", None) => Ok(Take::All),
        ("rest", None) => Ok(Take::Rest),
        ("all" | "rest", Some(_)) => Err(refuse("this take has no amount")),
        ("fixed", Some(amount)) if amount > Decimal::ZERO => {
            Ok(Take::Fixed(typed_money(id, amount, currency)?))
        }
        ("percent", Some(percent))
            if percent > Decimal::ZERO && percent <= Decimal::ONE_HUNDRED =>
        {
            Ok(Take::Percent(percent))
        }
        ("fixed", _) => Err(refuse("a fixed take needs a positive amount")),
        ("percent", _) => Err(refuse(
            "a percent take needs a value above 0 and at most 100",
        )),
        (other, _) => Err(refuse(&format!(
            "unknown take '{other}'; use all, percent, fixed or rest"
        ))),
    }
}

fn parse_condition(
    id: i64,
    attribute: &str,
    operator: &str,
    value: &str,
) -> Result<Condition, Status> {
    let refuse = |what: &str| crate::i18n::status_args(
        tonic::Code::InvalidArgument,
        "server-template-4f7d7d4c903f",
        &[
            ("v0", format!("{}", id)),
            ("detail1", format!("{}", what)),
        ],
    );
    let operator: Operator = operator.parse().map_err(|_| {
        refuse(&format!(
            "unknown operator '{operator}'; use is, under or not"
        ))
    })?;
    let value = value.trim();
    let test = match attribute {
        "account" => Test::Account(parsed_number(value, "value")?),
        "class" => Test::Class(
            StatementClass::parse(value).ok_or_else(|| refuse("a class is A, P, N or V"))?,
        ),
        "side" => Test::Side(
            value.parse().map_err(|_| refuse("a side is debit or credit"))?,
        ),
        "currency" => {
            let currency = value.to_ascii_uppercase();
            crate::column_types::money::require_iso_currency_code(&currency)
                .map_err(|error| refuse(&error))?;
            Test::Currency(currency)
        }
        other => {
            return Err(refuse(&format!(
                "unknown attribute '{other}'; use account, class, side or currency"
            )));
        }
    };
    if operator == Operator::Under && !matches!(test, Test::Account(_)) {
        return Err(refuse("only an account is matched with under"));
    }
    Ok(Condition { operator, test })
}

/// One stored line row, with its target account resolved to a path.
struct LineRow {
    id: i64,
    label: Option<String>,
    kind: String,
    group_by: String,
    take: String,
    take_amount: Option<Decimal>,
    take_quantity: Option<Decimal>,
    when: String,
    target_mode: String,
    target_account: Option<AccountNumber>,
    counter_account: Option<AccountNumber>,
    rewrite_from: Option<String>,
}

fn validate_counter(
    id: i64,
    counter: Option<&AccountNumber>,
    currency: &str,
    denominations: &BTreeMap<AccountNumber, String>,
) -> Result<(), Status> {
    if let Some(denomination) = counter.and_then(|account| denominations.get(account)) {
        if denomination != currency {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-07063c26d62e",
                &[
                    ("v0", format!("{}", id)),
                    ("v1", format!("{}", currency)),
                ],
            ));
        }
    }
    Ok(())
}

fn parse_line(
    row: LineRow,
    conditions: Vec<Condition>,
    currency: &str,
    denominations: &BTreeMap<AccountNumber, String>,
) -> Result<Line, Status> {
    let id = row.id;
    validate_counter(id, row.counter_account.as_ref(), currency, denominations)?;
    let refuse = |what: &str| crate::i18n::status_args(
        tonic::Code::InvalidArgument,
        "server-template-8a7acabc0f46",
        &[
            ("v0", format!("{}", id)),
            ("detail1", format!("{}", what)),
        ],
    );
    let kind: LineKind = parse_choice(id, "kind", row.kind.trim())?;
    let group_by: GroupBy = parse_choice(id, "group_by", row.group_by.trim())?;
    let when: When = parse_choice(id, "when_sign", row.when.trim())?;
    let target = match (
        row.target_mode.trim(),
        row.target_account,
        present(row.rewrite_from),
    ) {
        ("fixed", Some(path), None) => Target::Fixed(path),
        ("same", None, None) => Target::Same,
        ("rewrite", Some(to), Some(from)) => Target::Rewrite {
            from: parsed_number(&from, "rewrite_from")?,
            to,
        },
        ("fixed", None, _) => return Err(refuse("a fixed target needs a target account")),
        ("fixed", Some(_), Some(_)) => return Err(refuse("only a rewrite takes rewrite_from")),
        ("same", ..) => {
            return Err(refuse(
                "the same account takes no target account and no rewrite_from",
            ));
        }
        ("rewrite", ..) => {
            return Err(refuse(
                "a rewrite needs the old prefix in rewrite_from and the new prefix as target account",
            ));
        }
        (other, ..) => {
            return Err(refuse(&format!(
                "unknown target_mode '{other}'; use fixed, same or rewrite"
            )));
        }
    };
    if kind == LineKind::Manual {
        if !conditions.is_empty() {
            return Err(refuse("a manual line takes no source conditions"));
        }
        let Target::Fixed(target) = target else {
            return Err(refuse(
                "a manual line carries a typed amount to one fixed target account",
            ));
        };
        if row.take.trim() != "fixed" || group_by != GroupBy::Total || when != When::Any {
            return Err(refuse(
                "a manual line uses fixed take, total grouping and any sign",
            ));
        }
        let amount = row
            .take_amount
            .filter(|amount| !amount.is_zero())
            .ok_or_else(|| refuse("a typed amount must not be empty or zero"))?;
        return Ok(Line {
            id,
            label: present(row.label),
            counter_account: row.counter_account,
            body: Body::Typed {
                amount: typed_money(id, amount, currency)?,
                quantity: typed_quantity(id, row.take_quantity, &target, currency, denominations)?,
                target,
            },
        });
    }
    if row.take_quantity.is_some() {
        return Err(refuse("only a manual line takes a quantity"));
    }
    if group_by == GroupBy::Total && !matches!(target, Target::Fixed(_)) {
        return Err(refuse(
            "the same account and a rewrite need group_by account",
        ));
    }
    let take = parse_take(id, row.take.trim(), row.take_amount, currency)?;
    let body = if conditions.is_empty() {
        Body::Incomplete
    } else {
        Body::Read {
            reader: LineReader::Query(Query {
                conditions,
                group_by,
                target,
            }),
            take,
            when,
        }
    };
    Ok(Line {
        id,
        label: present(row.label),
        counter_account: row.counter_account,
        body,
    })
}

/// Reads and shapes the carry-forward tables of one profile.
async fn load_transfers(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    profile_name: &str,
    year: &PeriodContext,
) -> Result<Vec<Transfer>, Status> {
    let transfer_rows = sqlx::query!(
        r#"SELECT id, source_period_id,
                  conversion_rate AS "conversion_rate!: OptionalStoredAmount", conversion_reason
         FROM carryovers WHERE schema_id = $1 AND deleted = FALSE ORDER BY id"#,
        schema_id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(read_error)?;
    let line_rows = sqlx::query!(
        r#"SELECT id, transfer_id, label, kind, group_by, take,
                  take_amount AS "take_amount!: OptionalStoredAmount",
                  take_quantity AS "take_quantity!: OptionalStoredAmount",
                  when_sign, target_mode, target_account, counter_account, rewrite_from
           FROM carryover_lines WHERE schema_id = $1 AND deleted = FALSE ORDER BY id"#,
        schema_id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(read_error)?;
    let condition_rows = sqlx::query!(
        "SELECT id, line_id, attribute, operator, value
         FROM carryover_conditions WHERE schema_id = $1 AND deleted = FALSE ORDER BY id",
        schema_id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(read_error)?;
    if transfer_rows.is_empty() && line_rows.is_empty() && condition_rows.is_empty() {
        return Ok(Vec::new());
    }

    let mut conditions = BTreeMap::<i64, Vec<Condition>>::new();
    for row in condition_rows {
        let id = row.id;
        let attribute = row.attribute;
        let operator = row.operator;
        let value = row.value;
        let line_id = row.line_id;
        conditions.entry(line_id).or_default().push(parse_condition(
            id,
            attribute.trim(),
            operator.trim(),
            &value,
        )?);
    }

    let tracking =
        crate::modules::accounting::accounts::tracking::resolve_account_tracking_relation(
            &mut **tx,
            profile_name,
        )
        .await?;
    let paths =
        crate::modules::accounting::accounts::tracking::load_account_numbers(&mut **tx, &tracking)
            .await?;
    let denominations = load_account_denomination_currencies(tx, year).await?;
    let mut lines = BTreeMap::<i64, Vec<Line>>::new();
    for row in line_rows {
        let id = row.id;
        let target_account = match row.target_account {
            Some(account) => Some(paths.get(&account).cloned().ok_or_else(|| {
                crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-7d5c20117ef2",
                    &[
                        ("v0", format!("{}", id)),
                    ],
                )
            })?),
            None => None,
        };
        let counter_account = match row.counter_account {
            Some(account) => Some(paths.get(&account).cloned().ok_or_else(|| {
                crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-23b476273cc3",
                    &[
                        ("v0", format!("{}", id)),
                    ],
                )
            })?),
            None => None,
        };
        let line = parse_line(
            LineRow {
                id,
                label: row.label,
                kind: row.kind,
                group_by: row.group_by,
                take: row.take,
                take_amount: row.take_amount.read("take_amount").map_err(row_error)?.map(|value| value.0),
                take_quantity: row.take_quantity.read("take_quantity").map_err(row_error)?.map(|value| value.0),
                when: row.when_sign,
                target_mode: row.target_mode,
                target_account,
                counter_account,
                rewrite_from: row.rewrite_from,
            },
            conditions.remove(&id).unwrap_or_default(),
            &year.currency,
            &denominations,
        )?;
        let transfer_id = row.transfer_id;
        lines.entry(transfer_id).or_default().push(line);
    }
    if let Some(orphan) = conditions.keys().next() {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-67d66d860365",
            &[
                ("v0", format!("{}", orphan)),
            ],
        ));
    }

    let mut transfers = Vec::with_capacity(transfer_rows.len());
    for row in transfer_rows {
        let id = row.id;
        transfers.push(Transfer {
            id,
            source_period_id: row.source_period_id,
            rate: row.conversion_rate.read("conversion_rate").map_err(row_error)?.map(|value| value.0),
            rate_reason: present(row.conversion_reason),
            lines: lines.remove(&id).unwrap_or_default(),
        });
    }
    if let Some(orphan) = lines.values().flatten().next() {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-93fba73c2d5a",
            &[
                ("v0", format!("{}", orphan.id)),
            ],
        ));
    }
    Ok(transfers)
}

/// The financial year of a profile: its one annual period.
async fn profile_year(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
) -> Result<Option<PeriodContext>, Status> {
    let ids: Vec<i64> = sqlx::query_scalar!(
        "SELECT id FROM periods WHERE schema_id = $1 AND financial_year_id IS NULL",
        schema_id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(read_error)?;
    match ids.as_slice() {
        [] => Ok(None),
        [id] => load_period_context(tx, *id).await.map(Some),
        _ => Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-973e39821f8f",
        )),
    }
}

/// Foreign quantity a typed amount carries. A target kept in a foreign
/// currency needs one; a target kept in this profile's currency takes none.
fn typed_quantity(
    line_id: i64,
    quantity: Option<Decimal>,
    target: &AccountNumber,
    currency: &str,
    denominations: &BTreeMap<AccountNumber, String>,
) -> Result<Option<IsoMoney>, Status> {
    let refuse = |what: String| crate::i18n::status_args(
        tonic::Code::InvalidArgument,
        "server-template-8a7acabc0f46",
        &[
            ("v0", format!("{}", line_id)),
            ("detail1", format!("{}", what)),
        ],
    );
    let denomination = denominations
        .get(target)
        .ok_or_else(|| missing_target(target))?;
    match (quantity, denomination == currency) {
        (None, true) => Ok(None),
        (Some(quantity), false) => Ok(Some(typed_money(line_id, quantity, denomination)?)),
        (None, false) => Err(refuse(format!(
            "its target is kept in {denomination}; enter the quantity"
        ))),
        (Some(_), true) => Err(refuse(format!(
            "its target is kept in {currency}; a quantity does not apply"
        ))),
    }
}

/// Checks what only the database can tell: predecessor years, currencies and
/// the currencies target accounts are kept in.
async fn validate(
    tx: &mut Transaction<'_, Postgres>,
    year: &PeriodContext,
    transfers: &[Transfer],
) -> Result<(), Status> {
    let mut sources = BTreeSet::new();
    for transfer in transfers {
        let refuse =
            |what: &str| crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-b70ce4c031e5",
                &[
                    ("v0", format!("{}", transfer.id)),
                    ("detail1", format!("{}", what)),
                ],
            );
        let Some(source_id) = transfer.source_period_id else {
            if transfer
                .lines
                .iter()
                .any(|line| matches!(line.body, Body::Read { .. }))
            {
                return Err(refuse(
                    "without a predecessor year it carries typed amounts only",
                ));
            }
            if transfer.rate.is_some() {
                return Err(refuse(
                    "without a predecessor year it has nothing to convert",
                ));
            }
            continue;
        };
        if !sources.insert(source_id) {
            return Err(refuse(
                "another transfer already reads this predecessor year",
            ));
        }
        let annual: Option<bool> = sqlx::query_scalar!(
            r#"SELECT financial_year_id IS NULL AS "annual!" FROM periods WHERE id = $1"#,
            source_id,
        )
        .fetch_optional(&mut **tx)
        .await
        .map_err(read_error)?;
        match annual {
            None => return Err(refuse("its predecessor year does not exist")),
            Some(false) => {
                return Err(refuse("it must read a whole year, not a period inside one"));
            }
            Some(true) => {}
        }
        let source = load_period_context(tx, source_id).await?;
        if source.schema_id == year.schema_id {
            return Err(refuse("it must read another profile's year"));
        }
        if source.end >= year.start {
            return Err(refuse(
                "it must read a year that ends before this one starts",
            ));
        }
        match (source.currency == year.currency, transfer.rate) {
            (true, Some(_)) => {
                return Err(refuse(
                    "both years use the same currency, so it takes no conversion rate",
                ));
            }
            (false, None) => {
                return Err(refuse(&format!(
                    "the predecessor keeps its books in {} and this year in {}; enter a conversion rate",
                    source.currency, year.currency
                )));
            }
            (false, Some(rate)) if rate <= Decimal::ZERO => {
                return Err(refuse("the conversion rate must be positive"));
            }
            (false, Some(_)) if transfer.rate_reason.is_none() => {
                return Err(refuse("a conversion rate needs a reason"));
            }
            _ => {}
        }
    }
    Ok(())
}

/// Classes of the predecessor's accounts, loaded only when a line reads them.
async fn load_classes(
    tx: &mut Transaction<'_, Postgres>,
    source: &PeriodContext,
) -> Result<Classes, Status> {
    let catalogue = crate::modules::accounting::periods::profit_loss::catalogue_accounts(tx, &source.profile_name).await?;
    let tracking =
        crate::modules::accounting::accounts::tracking::resolve_account_tracking_relation(
            &mut **tx,
            &source.profile_name,
        )
        .await?;
    let paths =
        crate::modules::accounting::accounts::tracking::load_account_numbers(&mut **tx, &tracking)
            .await?;
    let mut classes = BTreeMap::new();
    for (account, class) in catalogue {
        let Some(class) = class.filter(|class| !class.is_empty()) else {
            continue;
        };
        let class = StatementClass::parse(&class).ok_or_else(|| {
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-e085ac98e1b6")
        })?;
        if let Some(path) = paths.get(&account) {
            classes.insert(path.clone(), class);
        }
    }
    Ok(Classes(classes))
}

fn reads_classes(transfer: &Transfer) -> bool {
    transfer.lines.iter().any(|line| match &line.body {
        Body::Read {
            reader: LineReader::Query(query),
            ..
        } => query
            .conditions
            .iter()
            .any(|condition| matches!(condition.test, Test::Class(_))),
        Body::Typed { .. } | Body::Incomplete => false,
    })
}

/// Reads the predecessor year of a transfer, live or from its closed snapshot.
async fn read_source(
    tx: &mut Transaction<'_, Postgres>,
    transfer: &Transfer,
    year: &PeriodContext,
) -> Result<SourceData, Status> {
    let Some(source_id) = transfer.source_period_id else {
        return Ok(SourceData::empty(&year.currency));
    };
    let source = load_period_context(tx, source_id).await?;
    let mut aggregates = Box::pin(account_balances(tx, source.clone())).await?;
    undo_income_transfer(tx, &source, &mut aggregates).await?;
    let quantities = Box::pin(account_denomination_balances(tx, source.clone())).await?;
    let classes = if reads_classes(transfer) {
        let classes = load_classes(tx, &source).await?;
        for number in aggregates.keys().chain(quantities.keys().map(|(number, _)| number)) {
            if classes.of(number).is_none() {
                return Err(crate::i18n::status_args(
                    tonic::Code::FailedPrecondition,
                    "server-template-ea26742efca7",
                    &[("v0", number.to_string())],
                ));
            }
        }
        classes
    } else {
        Classes::default()
    };
    Ok(SourceData {
        currency: source.currency.clone(),
        direct: aggregates,
        quantities,
        denominations: load_account_denomination_currencies(tx, &source).await?,
        classes,
    })
}

/// Reads the predecessor as it stood before its closing moved expenses and
/// revenue into the result account, the way its financial statements read it.
/// Otherwise closing would empty those accounts and change every line that
/// reads them between the open and the closed year.
async fn undo_income_transfer(
    tx: &mut Transaction<'_, Postgres>,
    source: &PeriodContext,
    aggregates: &mut BTreeMap<AccountNumber, IsoMoney>,
) -> Result<(), Status> {
    let relations = resolve_accounting_relations_for_schema_id(tx, source.schema_id).await?;
    let accounts =
        crate::modules::accounting::accounts::tracking::resolve_account_tracking_relation(
            &mut **tx,
            &source.profile_name,
        )
        .await?;
    let account_paths =
        crate::modules::accounting::accounts::tracking::load_account_numbers(&mut **tx, &accounts)
            .await?;
    let rows = sqlx::query!(
        r#"SELECT line.account_ref AS account_id,
                  COALESCE(SUM(line.amount) FILTER (WHERE line.side = 'debit'), 0)
                  - COALESCE(SUM(line.amount) FILTER (WHERE line.side = 'credit'), 0)
                      AS "balance!: StoredValue<stored_decimal::StoredDecimal>"
           FROM pl_transfers run
           JOIN journal_lines line ON line.journal_book_id = run.journal_id
                                  AND line.schema_id = $2 AND line.deleted = FALSE
           WHERE run.period_id = $1 AND run.reversed_at IS NULL
           GROUP BY line.account_ref"#,
        source.id, relations.schema_id(),
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(read_error)?;
    for row in rows {
        let account_id = row.account_id;
        let amount = row.balance.read("balance").map_err(stored_amount_read_error)?;
        let moved = money_from_decimal(amount.0, &source.currency).map_err(crate::error::internal)?;
        let segments = account_paths.get(&account_id).ok_or_else(|| {
            crate::error::internal(format!(
                "Account {account_id} of the income transfer is missing from the account hierarchy"
            ))
        })?;
        let balance = aggregates
            .entry(segments.clone())
            .or_insert(zero_money(&source.currency)?);
        *balance = (*balance).sub(moved).map_err(crate::error::money)?;
    }
    Ok(())
}

/// The predecessor's accounts as records, converted into `currency`.
fn records(
    source: &SourceData,
    rate: Option<Decimal>,
    currency: &str,
) -> Result<Vec<Record>, Status> {
    let mut accounts = source.direct.keys().cloned().collect::<BTreeSet<_>>();
    accounts.extend(source.quantities.keys().map(|(path, _)| path.clone()));
    let mut records = Vec::new();
    let target_currency = zero_money(currency)?.currency();
    for account in accounts {
        let amount = source
            .direct
            .get(&account)
            .copied()
            .unwrap_or(zero_money(&source.currency)?);
        let denomination = source
            .denominations
            .get(&account)
            .cloned()
            .unwrap_or_else(|| source.currency.clone());
        let quantity = if denomination == source.currency {
            zero_money(&denomination)?
        } else {
            source
                .quantities
                .get(&(account.clone(), denomination.clone()))
                .copied()
                .unwrap_or(zero_money(&denomination)?)
        };
        if amount.is_zero() && quantity.is_zero() {
            continue;
        }
        let converted = match rate {
            Some(rate) => {
                if rate <= Decimal::ZERO {
                    return Err(crate::error::money(rusty_money::MoneyError::InvalidRatio));
                }
                rusty_money::ExchangeRate::new(amount.currency(), target_currency, Decimal::ONE)
                    .and_then(|identity| identity.convert(&amount))
                    .and_then(|converted| converted.div(rate))
                    .map_err(crate::error::money)?
            }
            None => amount,
        };
        records.push(Record {
            class: source.classes.of(&account),
            account,
            amount,
            converted: round_money(converted, MoneyRounding::HalfUp),
            denomination,
            quantity,
        });
    }
    Ok(records)
}

fn sum_money(
    values: impl IntoIterator<Item = IsoMoney>,
    currency: &str,
) -> Result<IsoMoney, Status> {
    values
        .into_iter()
        .try_fold(zero_money(currency)?, |total, value| {
            total.add(value).map_err(crate::error::money)
        })
}

/// Apportions a fixed line across its debit and credit contributors using centralized exact allocation.
fn apportion_fixed(
    group: &[usize],
    values: &[IsoMoney],
    share: Decimal,
    wanted: IsoMoney,
) -> Result<Vec<IsoMoney>, Status> {
    let currency = wanted.currency().iso_alpha_code;
    let positive = group
        .iter()
        .copied()
        .filter(|&index| values[index].is_positive())
        .collect::<Vec<_>>();
    let negative = group
        .iter()
        .copied()
        .filter(|&index| values[index].is_negative())
        .collect::<Vec<_>>();
    let negative_wanted = if positive.is_empty() {
        wanted.abs()
    } else {
        sum_money(negative.iter().map(|&index| values[index].abs()), currency)?
            .mul(share)
            .map_err(crate::error::money)?
            .round(wanted.currency().exponent, rusty_money::Round::HalfUp)
    };
    let positive_wanted = if negative.is_empty() {
        wanted
    } else {
        wanted.add(negative_wanted).map_err(crate::error::money)?
    };
    let mut assigned = BTreeMap::new();
    for (indices, total, credit) in [
        (&positive, positive_wanted, false),
        (&negative, negative_wanted, true),
    ] {
        if indices.is_empty() {
            continue;
        }
        let shares = indices
            .iter()
            .map(|&index| money_share(values[index].abs()))
            .collect::<Result<Vec<_>, _>>()?;
        let parts = total.allocate(shares).map_err(crate::error::money)?;
        for (&index, part) in indices.iter().zip(parts) {
            assigned.insert(index, if credit { -part } else { part });
        }
    }
    group
        .iter()
        .map(|index| {
            Ok(assigned
                .get(index)
                .copied()
                .unwrap_or(zero_money(currency)?))
        })
        .collect()
}

struct PendingAllocation {
    line_id: i64,
    share: Decimal,
    amount: IsoMoney,
    quantity: IsoMoney,
    target: AccountNumber,
}

fn allocate_requests(
    original: IsoMoney,
    requests: &[IsoMoney],
    overdrawn: bool,
) -> Result<Vec<IsoMoney>, Status> {
    let currency = original.currency().iso_alpha_code;
    if original.is_zero() {
        return Ok(vec![original; requests.len() + 1]);
    }
    let demand = sum_money(requests.iter().map(|value| value.abs()), currency)?;
    let magnitude = original.abs();
    let budget = if overdrawn {
        round_money(demand, MoneyRounding::HalfUp)
    } else {
        magnitude
    };
    let remainder = if overdrawn {
        zero_money(currency)?
    } else {
        let remaining = magnitude.sub(demand).map_err(crate::error::money)?;
        if remaining.is_negative() {
            zero_money(currency)?
        } else {
            remaining
        }
    };
    let mut shares = requests
        .iter()
        .map(|value| money_share(value.abs()))
        .collect::<Result<Vec<_>, _>>()?;
    shares.push(money_share(remainder)?);
    let budget = if original.is_negative() {
        -budget
    } else {
        budget
    };
    budget.allocate(shares).map_err(crate::error::money)
}

struct PlannedTargets {
    book: BTreeMap<(i64, Vec<usize>), IsoMoney>,
    quantities: BTreeMap<(i64, Vec<usize>, String), IsoMoney>,
}

fn planned_targets(
    lines: &[Line],
    records: &[Record],
    currency: &str,
    denominations: &BTreeMap<AccountNumber, String>,
) -> Result<PlannedTargets, Status> {
    let mut book = BTreeMap::<Vec<usize>, Vec<(i64, Decimal, IsoMoney)>>::new();
    let mut quantities = BTreeMap::<(Vec<usize>, String), Vec<(i64, Decimal, IsoMoney)>>::new();
    for line in lines {
        let Body::Read { reader, take, when } = &line.body else {
            continue;
        };
        if *take == Take::Rest {
            continue;
        }
        for group in reader.groups(records)? {
            if !denominations.contains_key(&group.target) {
                continue;
            }
            let total = sum_money(
                group.records.iter().map(|&index| records[index].converted),
                currency,
            )?;
            if !when.accepts(total) {
                continue;
            }
            let share = match *take {
                Take::All => Decimal::ONE,
                Take::Percent(percent) => percent / Decimal::from(100),
                Take::Fixed(_) if total.is_zero() => continue,
                Take::Fixed(amount) => {
                    amount
                        .abs()
                        .amount()
                        .checked_div(*total.abs().amount())
                        .ok_or_else(|| crate::error::money(rusty_money::MoneyError::Overflow))?
                }
                Take::Rest => unreachable!(),
            };
            let wanted = match *take {
                Take::Fixed(amount) => {
                    if total.is_negative() {
                        -amount
                    } else {
                        amount
                    }
                }
                _ => total.mul(share).map_err(crate::error::money)?,
            };
            book.entry(group.records.clone())
                .or_default()
                .push((line.id, share.clone(), wanted));
            let mut by_currency = BTreeMap::<String, Vec<usize>>::new();
            for &index in &group.records {
                by_currency
                    .entry(records[index].denomination.clone())
                    .or_default()
                    .push(index);
            }
            for (denomination, _) in by_currency {
                quantities
                    .entry((group.records.clone(), denomination))
                    .or_default()
                    .push((line.id, share.clone(), wanted));
            }
        }
    }
    let mut planned = PlannedTargets {
        book: BTreeMap::new(),
        quantities: BTreeMap::new(),
    };
    let fixed = lines
        .iter()
        .filter(|line| {
            matches!(
                &line.body,
                Body::Read {
                    take: Take::Fixed(_) | Take::All,
                    ..
                }
            )
        })
        .map(|line| line.id)
        .collect::<BTreeSet<_>>();
    for (indices, requests) in book {
        let total = sum_money(
            indices.iter().map(|&index| records[index].converted),
            currency,
        )?;
        let mut reserved = zero_money(currency)?;
        let mut percentages = Vec::new();
        for (id, _, wanted) in requests {
            if fixed.contains(&id) {
                let wanted = wanted.allocate(vec![1]).map_err(crate::error::money)?[0];
                reserved = reserved.add(wanted).map_err(crate::error::money)?;
                planned.book.insert((id, indices.clone()), wanted);
            } else {
                percentages.push((id, wanted));
            }
        }
        if percentages.is_empty() {
            continue;
        }
        let remaining = total.sub(reserved).map_err(crate::error::money)?;
        let requests = percentages
            .iter()
            .map(|(_, wanted)| *wanted)
            .collect::<Vec<_>>();
        let demand = sum_money(requests.iter().map(|wanted| wanted.abs()), currency)?;
        let usable = !remaining.is_zero() && remaining.is_negative() == total.is_negative();
        let parts = if usable {
            allocate_requests(
                remaining,
                &requests,
                demand.gt(&remaining.abs()).map_err(crate::error::money)?,
            )?
        } else {
            allocate_requests(total, &requests, true)?
        };
        for ((id, _), part) in percentages.into_iter().zip(parts) {
            planned.book.insert((id, indices.clone()), part);
        }
    }
    for ((indices, denomination), requests) in quantities {
        let total = sum_money(
            indices
                .iter()
                .filter(|&&index| records[index].denomination == denomination)
                .map(|&index| records[index].quantity),
            &denomination,
        )?;
        let shares = requests
            .iter()
            .try_fold(Decimal::ZERO, |total, (_, share, _)| total.checked_add(*share))
            .ok_or_else(|| crate::error::money(rusty_money::MoneyError::Overflow))?;
        let basis = sum_money(
            indices.iter().map(|&index| records[index].converted),
            currency,
        )?
        .abs();
        let mut weights = if basis.is_zero() {
            requests
                .iter()
                .map(|(_, share, _)| quantity_share(*share))
                .collect::<Result<Vec<_>, _>>()?
        } else {
            requests
                .iter()
                .map(|(_, _, wanted)| money_share(wanted.abs()))
                .collect::<Result<Vec<_>, _>>()?
        };
        let remainder = if basis.is_zero() {
            let remainder = Decimal::ONE - shares;
            if remainder <= Decimal::ZERO {
                0
            } else {
                quantity_share(remainder)?
            }
        } else {
            let demand = sum_money(requests.iter().map(|(_, _, wanted)| wanted.abs()), currency)?;
            let remaining = basis.sub(demand).map_err(crate::error::money)?;
            if remaining.is_negative() {
                0
            } else {
                money_share(remaining)?
            }
        };
        weights.push(remainder);
        let budget = if shares > Decimal::ONE {
            total
                .mul(shares)
                .map_err(crate::error::money)?
                .round(total.currency().exponent, rusty_money::Round::HalfUp)
        } else {
            total
        };
        let parts = if total.is_zero() {
            vec![total; requests.len() + 1]
        } else {
            budget
                .allocate(weights)
                .map_err(crate::error::money)?
        };
        for ((id, _, _), part) in requests.into_iter().zip(parts) {
            planned
                .quantities
                .insert((id, indices.clone(), denomination.clone()), part);
        }
    }
    Ok(planned)
}

fn apportion_remaining(
    group: &[usize],
    original: &[IsoMoney],
    reserved: &[IsoMoney],
    share: Decimal,
    wanted: IsoMoney,
) -> Result<Vec<IsoMoney>, Status> {
    let available = original
        .iter()
        .zip(reserved)
        .map(|(value, reserved)| value.sub(*reserved).map_err(crate::error::money))
        .collect::<Result<Vec<_>, _>>()?;
    let total = sum_money(
        group.iter().map(|&index| available[index]),
        wanted.currency().iso_alpha_code,
    )?;
    let use_available = wanted.is_zero()
        || (!total.is_zero()
            && wanted.is_negative() == total.is_negative()
            && wanted
                .abs()
                .lte(&total.abs())
                .map_err(crate::error::money)?);
    let factor = if use_available && !total.is_zero() {
        wanted
            .abs()
            .amount()
            .checked_div(*total.abs().amount())
            .ok_or_else(|| crate::error::money(rusty_money::MoneyError::Overflow))?
    } else if use_available && total.is_zero() {
        let currency = wanted.currency().iso_alpha_code;
        let negative_original = sum_money(
            group
                .iter()
                .filter(|&&index| original[index].is_negative())
                .map(|&index| original[index].abs()),
            currency,
        )?;
        let negative_available = sum_money(
            group
                .iter()
                .filter(|&&index| available[index].is_negative())
                .map(|&index| available[index].abs()),
            currency,
        )?;
        let desired = negative_original
            .mul(share)
            .map_err(crate::error::money)?
            .round(wanted.currency().exponent, rusty_money::Round::HalfUp);
        if negative_available.is_zero() {
            share
        } else {
            desired
                .amount()
                .checked_div(*negative_available.amount())
                .ok_or_else(|| crate::error::money(rusty_money::MoneyError::Overflow))?
        }
    } else {
        share
    };
    apportion_fixed(
        group,
        if use_available { &available } else { original },
        factor,
        wanted,
    )
}

/// Runs every line of a transfer over the predecessor's records: parts first,
/// then the rest, then the checks.
fn evaluate(
    lines: &[Line],
    records: Vec<Record>,
    currency: &str,
    denominations: &BTreeMap<AccountNumber, String>,
) -> Result<Evaluation, Status> {
    let count = records.len();
    let mut evaluation = Evaluation {
        taken: vec![zero_money(currency)?; count],
        taken_quantity: records
            .iter()
            .map(|record| IsoMoney::from_decimal(Decimal::ZERO, record.quantity.currency()))
            .collect(),
        taken_share: vec![Decimal::ZERO; count],
        takers: vec![Vec::new(); count],
        ..Default::default()
    };
    for line in lines {
        validate_counter(line.id, line.counter_account.as_ref(), currency, denominations)?;
        if let Some(counter) = &line.counter_account {
            if !denominations.contains_key(counter) {
                evaluation.problems.push(Problem::MissingTarget {
                    line_id: line.id,
                    target: counter.clone(),
                });
            }
        }
        let Body::Typed {
            amount,
            quantity,
            target,
        } = &line.body
        else {
            continue;
        };
        if !denominations.contains_key(target) {
            evaluation.problems.push(Problem::MissingTarget {
                line_id: line.id,
                target: target.clone(),
            });
            continue;
        }
        evaluation.allocations.push(Allocation {
            line_id: line.id,
            is_counter: false,
            source: None,
            source_amount: None,
            share: None,
            target: target.clone(),
            amount: *amount,
            quantity: *quantity,
        });
    }
    let take = |evaluation: &mut Evaluation,
                line_id: i64,
                index: usize,
                share: Decimal,
                amount: IsoMoney,
                quantity: IsoMoney,
                target: &AccountNumber|
     -> Result<(), Status> {
        let record = &records[index];
        evaluation.taken[index] =
            evaluation.taken[index].add(amount).map_err(crate::error::money)?;
        evaluation.taken_quantity[index] =
            evaluation.taken_quantity[index].add(quantity).map_err(crate::error::money)?;
        evaluation.taken_share[index] = evaluation.taken_share[index]
            .checked_add(share)
            .ok_or_else(|| crate::error::money(rusty_money::MoneyError::Overflow))?;
        evaluation.takers[index].push(line_id);
        let target_denomination = &denominations[target];
        let quantity =
            if record.denomination == *target_denomination && *target_denomination != currency {
                Some(quantity)
            } else {
                if !quantity.is_zero() && record.denomination != currency {
                    evaluation.problems.push(Problem::QuantityNotCarried {
                        line_id,
                        account: target.clone(),
                        quantity,
                    });
                }
                None
            };
        evaluation.allocations.push(Allocation {
            line_id,
            is_counter: false,
            source: Some(record.account.clone()),
            source_amount: Some(record.amount),
            share: Some(share),
            target: target.clone(),
            amount,
            quantity,
        });
        Ok(())
    };
    let mut pending = (0..count)
        .map(|_| Vec::<PendingAllocation>::new())
        .collect::<Vec<_>>();
    let book_values = records
        .iter()
        .map(|record| record.converted)
        .collect::<Vec<_>>();
    let quantity_values = records
        .iter()
        .map(|record| record.quantity)
        .collect::<Vec<_>>();
    let mut reserved_book = vec![zero_money(currency)?; count];
    let mut reserved_quantity = quantity_values
        .iter()
        .map(|value| IsoMoney::from_decimal(Decimal::ZERO, value.currency()))
        .collect::<Vec<_>>();
    let planned = planned_targets(lines, &records, currency, denominations)?;
    let mut rest = Vec::new();
    for line in lines {
        let (reader, line_take, when) = match &line.body {
            Body::Read { reader, take, when } => (reader, take, when),
            Body::Incomplete => {
                evaluation
                    .problems
                    .push(Problem::MatchesNothing { line_id: line.id });
                continue;
            }
            Body::Typed { .. } => continue,
        };
        let groups = reader.groups(&records)?;
        if groups.is_empty() {
            evaluation
                .problems
                .push(Problem::MatchesNothing { line_id: line.id });
            continue;
        }
        if *line_take == Take::Rest {
            rest.push((line, reader, *when, groups));
            continue;
        }
        for group in groups {
            if !denominations.contains_key(&group.target) {
                evaluation.problems.push(Problem::MissingTarget {
                    line_id: line.id,
                    target: group.target,
                });
                continue;
            }
            let total = sum_money(
                group.records.iter().map(|&index| records[index].converted),
                currency,
            )?;
            if !when.accepts(total) {
                continue;
            }
            let share = match *line_take {
                Take::All => Decimal::ONE,
                Take::Percent(percent) => percent / Decimal::from(100),
                Take::Fixed(_) if total.is_zero() => {
                    evaluation
                        .problems
                        .push(Problem::FixedFromZero { line_id: line.id });
                    continue;
                }
                Take::Fixed(amount) => {
                    amount
                        .abs()
                        .amount()
                        .checked_div(*total.abs().amount())
                        .ok_or_else(|| crate::error::money(rusty_money::MoneyError::Overflow))?
                }
                Take::Rest => unreachable!("rest lines are taken after every part"),
            };
            let wanted = planned.book[&(line.id, group.records.clone())];
            let parts = apportion_remaining(
                &group.records,
                &book_values,
                &reserved_book,
                share.clone(),
                wanted,
            )?;
            let mut by_currency = BTreeMap::<String, Vec<usize>>::new();
            for &index in &group.records {
                by_currency
                    .entry(records[index].denomination.clone())
                    .or_default()
                    .push(index);
            }
            let mut assigned = BTreeMap::new();
            for (denomination, indices) in by_currency {
                let wanted = planned.quantities[&(line.id, group.records.clone(), denomination)];
                for (&index, value) in indices.iter().zip(apportion_remaining(
                    &indices,
                    &quantity_values,
                    &reserved_quantity,
                    share.clone(),
                    wanted,
                )?) {
                    assigned.insert(index, value);
                }
            }
            let quantities = group
                .records
                .iter()
                .map(|&index| assigned[&index])
                .collect::<Vec<_>>();
            for ((&index, amount), quantity) in group.records.iter().zip(&parts).zip(&quantities) {
                reserved_book[index] = reserved_book[index]
                    .add(*amount)
                    .map_err(crate::error::money)?;
                reserved_quantity[index] = reserved_quantity[index]
                    .add(*quantity)
                    .map_err(crate::error::money)?;
            }
            for ((&index, amount), quantity) in group.records.iter().zip(parts).zip(quantities) {
                pending[index].push(PendingAllocation {
                    line_id: line.id,
                    share: share.clone(),
                    amount,
                    quantity,
                    target: group.target.clone(),
                });
            }
        }
    }
    for (index, requests) in pending.iter().enumerate() {
        if requests.is_empty() {
            continue;
        }
        let record = &records[index];
        let shares = requests
            .iter()
            .try_fold(Decimal::ZERO, |total, request| total.checked_add(request.share))
            .ok_or_else(|| crate::error::money(rusty_money::MoneyError::Overflow))?;
        let amounts_requested = requests
            .iter()
            .map(|request| request.amount)
            .collect::<Vec<_>>();
        let quantities_requested = requests
            .iter()
            .map(|request| request.quantity)
            .collect::<Vec<_>>();
        let book_overdrawn = sum_money(
            amounts_requested.iter().map(|amount| amount.abs()),
            currency,
        )?
        .gt(&record.converted.abs())
        .map_err(crate::error::money)?;
        let quantity_overdrawn = sum_money(
            quantities_requested.iter().map(|amount| amount.abs()),
            record.denomination.as_str(),
        )?
        .gt(&record.quantity.abs())
        .map_err(crate::error::money)?;
        let amounts = allocate_requests(
            record.converted,
            &amounts_requested,
            shares > Decimal::ONE || book_overdrawn,
        )?;
        let quantities = allocate_requests(
            record.quantity,
            &quantities_requested,
            shares > Decimal::ONE || quantity_overdrawn,
        )?;
        for ((request, amount), quantity) in requests.iter().zip(amounts).zip(quantities) {
            take(
                &mut evaluation,
                request.line_id,
                index,
                request.share.clone(),
                amount,
                quantity,
                &request.target,
            )?;
        }
    }
    // Each account goes to the rest line that names it most precisely.
    let mut winners = vec![None; count];
    for (index, record) in records.iter().enumerate() {
        let candidates = rest
            .iter()
            .enumerate()
            .flat_map(|(position, (_, reader, _, groups))| {
                groups
                    .iter()
                    .position(|group| group.records.contains(&index))
                    .map(|group| (position, group, reader.precision(record)))
            })
            .collect::<Vec<_>>();
        let Some(best) = candidates.iter().map(|(_, _, precision)| *precision).max() else {
            continue;
        };
        let best = candidates
            .iter()
            .filter(|(_, _, precision)| *precision == best)
            .collect::<Vec<_>>();
        match best.as_slice() {
            [(position, group, _)] => winners[index] = Some((*position, *group)),
            tied => evaluation.problems.push(Problem::RestConflict {
                account: record.account.clone(),
                line_ids: tied
                    .iter()
                    .map(|(position, _, _)| rest[*position].0.id)
                    .collect(),
            }),
        }
    }
    for (position, (line, _, when, groups)) in rest.iter().enumerate() {
        for (group_position, group) in groups.iter().enumerate() {
            let won = group
                .records
                .iter()
                .copied()
                .filter(|&index| winners[index] == Some((position, group_position)))
                .filter(|&index| evaluation.taken_share[index] < Decimal::ONE)
                .collect::<Vec<_>>();
            if won.is_empty() {
                continue;
            }
            if !denominations.contains_key(&group.target) {
                evaluation.problems.push(Problem::MissingTarget {
                    line_id: line.id,
                    target: group.target.clone(),
                });
                continue;
            }
            let total = sum_money(
                won.iter()
                    .map(|&index| {
                        records[index].converted.sub(evaluation.taken[index])
                            .map_err(crate::error::money)
                    })
                    .collect::<Result<Vec<_>, _>>()?,
                currency,
            )?;
            if !when.accepts(total) {
                continue;
            }
            for index in won {
                let amount = records[index].converted.sub(evaluation.taken[index])
                    .map_err(crate::error::money)?;
                let quantity =
                    records[index].quantity.sub(evaluation.taken_quantity[index])
                        .map_err(crate::error::money)?;
                if amount.is_zero() && quantity.is_zero() {
                    continue;
                }
                let share = Decimal::ONE - evaluation.taken_share[index];
                take(
                    &mut evaluation,
                    line.id,
                    index,
                    share,
                    amount,
                    quantity,
                    &group.target,
                )?;
            }
        }
    }
    let order = lines
        .iter()
        .enumerate()
        .map(|(position, line)| {
            let phase = match &line.body {
                Body::Typed { .. } => 0,
                Body::Read {
                    take: Take::Rest, ..
                } => 2,
                _ => 1,
            };
            (line.id, (phase, position))
        })
        .collect::<BTreeMap<_, _>>();
    evaluation
        .allocations
        .sort_by_key(|allocation| order[&allocation.line_id]);
    for (index, record) in records.iter().enumerate() {
        let amount = record.converted.sub(evaluation.taken[index])
            .map_err(crate::error::money)?;
        let quantity = record.quantity.sub(evaluation.taken_quantity[index])
            .map_err(crate::error::money)?;
        if evaluation.taken_share[index] > Decimal::ONE
            || evaluation.taken[index]
                .abs()
                .gt(&record.converted.abs())
                .map_err(crate::error::money)?
            || evaluation.taken_quantity[index]
                .abs()
                .gt(&record.quantity.abs())
                .map_err(crate::error::money)?
        {
            evaluation.problems.push(Problem::UsedTwice {
                account: record.account.clone(),
                amount: -amount,
                line_ids: evaluation.takers[index].clone(),
            });
        } else if !amount.is_zero() || !quantity.is_zero() {
            evaluation.problems.push(Problem::LeftBehind {
                account: record.account.clone(),
                amount,
                quantity: (!quantity.is_zero()).then_some(quantity),
            });
        }
    }
    let mut allocations = Vec::with_capacity(evaluation.allocations.len());
    for allocation in std::mem::take(&mut evaluation.allocations) {
        let line = lines
            .iter()
            .find(|line| line.id == allocation.line_id)
            .expect("allocations belong to an evaluated line");
        allocations.push(allocation.clone());
        if let Some(counter) = &line.counter_account {
            if !denominations.contains_key(counter) {
                continue;
            }
            allocations.push(Allocation {
                target: counter.clone(),
                amount: -allocation.amount,
                quantity: None,
                is_counter: true,
                ..allocation
            });
        }
    }
    evaluation.allocations = allocations;
    evaluation.records = records;
    Ok(evaluation)
}

/// Evaluates one transfer against its predecessor as it stands now.
async fn evaluate_live(
    tx: &mut Transaction<'_, Postgres>,
    transfer: &Transfer,
    year: &PeriodContext,
    denominations: &BTreeMap<AccountNumber, String>,
) -> Result<Evaluation, Status> {
    let source = read_source(tx, transfer, year).await?;
    evaluate(
        &transfer.lines,
        records(&source, transfer.rate, &year.currency)?,
        &year.currency,
        denominations,
    )
}

/// Allocations stored when the transfer's predecessor closed, with the time
/// they were stored. `None` while the predecessor is open or nothing is stored.
async fn stored_allocations(
    tx: &mut Transaction<'_, Postgres>,
    transfer: &Transfer,
    currency: &str,
) -> Result<Option<(Vec<Allocation>, jiff::Timestamp)>, Status> {
    let Some(source_id) = transfer.source_period_id else {
        return Ok(None);
    };
    let source_period = load_period_context(tx, source_id).await?;
    if source_period.status != PeriodStatus::Closed {
        return Ok(None);
    }
    let rows = sqlx::query!(
        r#"SELECT line_id, source_account,
                  source_amount AS "source_amount!: OptionalStoredAmount", share, target_account,
                  amount AS "amount: StoredValue<stored_decimal::StoredDecimal>",
                  quantity AS "quantity!: OptionalStoredAmount", quantity_currency, is_counter,
                  stored_at AS "stored_at: StoredValue<jiff_sqlx::Timestamp>"
           FROM carryover_allocations WHERE transfer_id = $1 ORDER BY id"#,
        transfer.id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(read_error)?;
    let mut stored_at = None;
    let mut allocations = Vec::with_capacity(rows.len());
    for row in rows {
        let source = row.source_account;
        let target = row.target_account;
        let quantity = row.quantity.read("quantity").map_err(stored_amount_read_error)?;
        let quantity = match (quantity, row.quantity_currency.as_deref()) {
            (None, None) => None,
            (Some(amount), Some(currency)) => {
                Some(money_from_decimal(amount.0, currency).map_err(crate::error::internal)?)
            }
            _ => return Err(crate::error::data_loss("Stored money has an incomplete amount/currency pair")),
        };
        stored_at = Some(row.stored_at.read("stored_at").map_err(row_error)?.to_jiff());
        allocations.push(Allocation {
            line_id: row.line_id,
            is_counter: row.is_counter,
            source: source.map(|number| AccountNumber::parse(&number).map_err(crate::error::internal)).transpose()?,
            source_amount: {
                let source_currency = crate::column_types::money::require_iso_currency_code(
                    &source_period.currency,
                )
                .map_err(crate::error::internal)?;
                row.source_amount
                    .read("source_amount")
                    .map_err(stored_amount_read_error)?
                    .map(|amount| IsoMoney::from_decimal(amount.0, source_currency))
            },
            share: row.share
                .map(|share| common::decimal::parse_decimal_exact(&share).map_err(crate::error::data_loss))
                .transpose()?,
            target: AccountNumber::parse(&target).map_err(crate::error::internal)?,
            amount: {
                let amount = row.amount.read("amount").map_err(stored_amount_read_error)?;
                money_from_decimal(amount.0, currency).map_err(crate::error::internal)?
            },
            quantity,
        });
    }
    Ok(stored_at.map(|at| (allocations, at)))
}

pub(crate) fn missing_target(target: &AccountNumber) -> Status {
    crate::i18n::status_args(
        tonic::Code::FailedPrecondition,
        "server-template-e40054b91b77",
        &[("v0", format!("{}", target.to_string()))],
    )
}

/// Openings of the financial year `period` belongs to, from its carry-forward
/// tables. `None` when the profile has no carry-forward tables filled in.
pub(crate) async fn year_openings(
    tx: &mut Transaction<'_, Postgres>,
    period: &PeriodContext,
) -> Result<Option<YearOpenings>, Status> {
    if !super::enabled(tx, period.schema_id).await? { return Ok(None); }
    let transfers = load_transfers(tx, period.schema_id, &period.profile_name, period).await?;
    if transfers.is_empty() {
        return Ok(None);
    }
    let denominations = load_account_denomination_currencies(tx, period).await?;
    let mut openings = YearOpenings::default();
    for transfer in &transfers {
        if transfer.source_period_id.is_some() {
            continue;
        }
        let allocations = match stored_allocations(tx, transfer, &period.currency).await? {
            Some((allocations, _)) => allocations,
            None => {
                evaluate_live(tx, transfer, period, &denominations)
                    .await?
                    .allocations
            }
        };
        for allocation in allocations {
            // A target removed since the close is reported, not opened.
            if !denominations.contains_key(&allocation.target) {
                continue;
            }
            let mut book = match openings.book.get(&allocation.target) {
                Some(book) => *book,
                None => zero_money(&period.currency)?,
            };
            add(&mut book, allocation.amount)?;
            openings.book.insert(allocation.target.clone(), book);
            if let Some(quantity) = allocation
                .quantity
                .filter(|quantity| !quantity.is_zero())
            {
                let key = (allocation.target, quantity.currency().iso_alpha_code.to_owned());
                let mut total = match openings.quantities.get(&key) {
                    Some(total) => *total,
                    None => zero_money(&key.1)?,
                };
                add(&mut total, quantity)?;
                openings.quantities.insert(key, total);
            }
        }
    }
    Ok(Some(openings))
}

/// Recomputes what a profile's transfers store: allocations while their
/// predecessor year is closed, nothing while it is open.
async fn refresh(tx: &mut Transaction<'_, Postgres>, schema_id: i64, actor: Option<Uuid>) -> Result<(), Status> {
    let Some(year) = profile_year(tx, schema_id).await? else {
        return Ok(());
    };
    let transfers = load_transfers(tx, schema_id, &year.profile_name, &year).await?;
    validate(tx, &year, &transfers).await?;
    let removed: Vec<i64> = sqlx::query_scalar!(
        "SELECT DISTINCT posting.transfer_id
         FROM carryover_postings posting
         JOIN carryovers transfer ON transfer.id = posting.transfer_id
         WHERE posting.schema_id = $1 AND posting.reversed_at IS NULL AND transfer.deleted", schema_id,
    ).fetch_all(&mut **tx).await.map_err(read_error)?;
    for transfer in removed {
        reverse_postings(tx, &year, transfer, actor).await?;
        sqlx::query!("DELETE FROM carryover_allocations WHERE transfer_id = $1",
            transfer).execute(&mut **tx).await.map_err(write_error)?;
    }
    store(tx, &year, &transfers, actor).await
}

async fn store(
    tx: &mut Transaction<'_, Postgres>,
    year: &PeriodContext,
    transfers: &[Transfer],
    actor: Option<Uuid>,
) -> Result<(), Status> {
    let denominations = load_account_denomination_currencies(tx, year).await?;
    for transfer in transfers {
        reverse_postings(tx, year, transfer.id, actor).await?;
        sqlx::query!("DELETE FROM carryover_allocations WHERE transfer_id = $1",
            transfer.id)
            .execute(&mut **tx)
            .await
            .map_err(write_error)?;
        let closed = match transfer.source_period_id {
            Some(source_id) => {
                load_period_context(tx, source_id).await?.status == PeriodStatus::Closed
            }
            None => false,
        };
        if !closed {
            continue;
        }
        let evaluation = evaluate_live(tx, transfer, year, &denominations).await?;
        for allocation in &evaluation.allocations {
            let (quantity_currency, quantity) = allocation
                .quantity
                .map(|quantity| {
                    (quantity.currency().iso_alpha_code, *quantity.amount())
                })
                .unzip();
            sqlx::query!(
                r#"INSERT INTO carryover_allocations (
                       schema_id, transfer_id, line_id, source_account, source_amount, share,
                       target_account, amount, quantity, quantity_currency, is_counter
                   ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)"#,
                year.schema_id,
                transfer.id,
                allocation.line_id,
                allocation.source.as_ref().map(|path| path.to_string()),
                allocation.source_amount.map(|money| *money.amount()),
                allocation.share.as_ref().map(|share| format_decimal(share)),
                allocation.target.to_string(),
                *allocation.amount.amount(),
                quantity,
                quantity_currency,
                allocation.is_counter,
            )
            .execute(&mut **tx)
            .await
            .map_err(write_error)?;
        }
        if posting_difference(&evaluation.allocations, &year.currency)?.is_zero()
            && !evaluation.problems.iter().any(|problem| matches!(problem, Problem::MissingTarget { .. }))
        {
            post_allocations(tx, year, transfer, &evaluation.allocations, actor).await?;
        }
    }
    Ok(())
}

fn posting_difference(allocations: &[Allocation], currency: &str) -> Result<IsoMoney, Status> {
    let mut total = zero_money(currency)?;
    for allocation in allocations {
        add(&mut total, allocation.amount)?;
    }
    Ok(total)
}

fn posting_actor(actor: Option<Uuid>) -> Result<Uuid, Status> {
    actor.ok_or_else(|| crate::i18n::status(tonic::Code::Unauthenticated, "server-7df93c1edf89"))
}

async fn post_allocations(
    tx: &mut Transaction<'_, Postgres>,
    year: &PeriodContext,
    transfer: &Transfer,
    allocations: &[Allocation],
    actor: Option<Uuid>,
) -> Result<(), Status> {
    let mut groups = BTreeMap::<Option<i64>, Vec<&Allocation>>::new();
    for allocation in allocations.iter().filter(|allocation| !allocation.amount.is_zero()) {
        let line = transfer.lines.iter().find(|line| line.id == allocation.line_id)
            .ok_or_else(|| crate::error::internal("Carry-forward allocation has no rule"))?;
        let key = line.counter_account.as_ref().map(|_| line.id);
        groups.entry(key).or_default().push(allocation);
    }
    if groups.is_empty() {
        return Ok(());
    }
    let actor = posting_actor(actor)?;
    let relations = resolve_accounting_relations_for_schema_id(tx, year.schema_id).await?;
    let tracking = crate::modules::accounting::accounts::tracking::resolve_account_tracking_relation(
        &mut **tx, &year.profile_name,
    ).await?;
    let paths = crate::modules::accounting::accounts::tracking::load_account_numbers(&mut **tx, &tracking).await?;
    let accounts: BTreeMap<_, _> = paths.into_iter().map(|(id, path)| (path, id)).collect();
    let evidence_table: i64 = crate::catalog::repo::tables::id_in_schema(
        &mut **tx,
        year.schema_id,
        LINES,
    )
    .await
    .and_then(crate::catalog::repo::required)
    .map_err(read_error)?;
    for (line_id, allocations) in groups {
        let description = match line_id {
            Some(id) => {
                let label = transfer.lines.iter().find(|line| line.id == id)
                    .and_then(|line| line.label.clone()).unwrap_or_else(|| id.to_string());
                format!("Opening: carry-forward rule {label}")
            }
            None => "Opening: carry-forward".to_string(),
        };
        let journal = create_opening_journal(tx, &relations, year, &description).await?;
        let mut ids = Vec::new();
        for (index, allocation) in allocations.iter().enumerate() {
            let account = accounts.get(&allocation.target).ok_or_else(|| missing_target(&allocation.target))?;
            let side = if allocation.amount.is_positive() { Side::Debit } else { Side::Credit };
            let original = allocation.quantity.map(|quantity| {
                if side == Side::Debit { quantity } else { -quantity }
            });
            let amount = allocation.amount.abs();
            let id: i64 = sqlx::query_scalar!(
                "INSERT INTO journal_lines (schema_id, journal_book_id, line_number, account_ref, side, amount,
                                            description, original_currency, original_amount, conversion_evidence_id,
                                            conversion_table_definition_id, posting_date)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12) RETURNING id",
                relations.schema_id(), journal, i32::try_from(index + 1).map_err(crate::error::internal)?,
                *account, <&'static str>::from(side),
                *amount.amount(), description,
                original.map(|money| money.currency().iso_alpha_code),
                original.map(|money| *money.amount()),
                original.map(|_| allocation.line_id), original.map(|_| evidence_table),
                year.start.to_sqlx() as _,
            ).fetch_one(&mut **tx).await.map_err(write_error)?;
            ids.push(id);
        }
        finish_opening_journal(tx, &relations, journal, &ids, actor).await?;
        sqlx::query!("INSERT INTO carryover_postings (schema_id, transfer_id, line_id, journal_id, created_by) VALUES ($1, $2, $3, $4, $5)",
            year.schema_id, transfer.id, line_id, journal, actor)
            .execute(&mut **tx).await.map_err(write_error)?;
    }
    Ok(())
}

async fn create_opening_journal(
    tx: &mut Transaction<'_, Postgres>,
    relations: &crate::modules::accounting::relations::AccountingRelations,
    year: &PeriodContext,
    description: &str,
) -> Result<i64, Status> {
    let period = crate::modules::accounting::periods::lifecycle::lookup_accounting_period(tx, year.schema_id, year.start).await?;
    sqlx::query_scalar!(
        "INSERT INTO journal_books (schema_id, journal_name, currency, description, accounting_period_id)
         VALUES ($1, $2, $3, $4, $5) RETURNING id",
        relations.schema_id(), format!("O{}", &Uuid::new_v4().simple().to_string()[..9]), year.currency, description, period,
    ).fetch_one(&mut **tx).await.map_err(write_error)
}

async fn finish_opening_journal(
    tx: &mut Transaction<'_, Postgres>,
    relations: &crate::modules::accounting::relations::AccountingRelations,
    journal: i64,
    lines: &[i64],
    actor: Uuid,
) -> Result<(), Status> {
    crate::modules::accounting::accounts::tracking::record_journal_lines(tx, relations, lines).await?;
    crate::modules::accounting::posting::refresh_journal_totals(tx, relations, journal).await?;
    sqlx::query!(
        "UPDATE journal_books SET closed_at = CURRENT_TIMESTAMP, closed_by = $2 WHERE id = $1 AND schema_id = $3",
        journal, actor, relations.schema_id(),
    ).execute(&mut **tx).await.map_err(write_error)?;
    crate::search::enqueue_search_index_job(
        tx, relations.profile_name(), common::search::JOURNAL_TABLE_NAME,
        journal, crate::search::SearchIndexOperation::Upsert,
    ).await.map_err(crate::error::internal)?;
    Ok(())
}

async fn reverse_postings(
    tx: &mut Transaction<'_, Postgres>,
    year: &PeriodContext,
    transfer: i64,
    actor: Option<Uuid>,
) -> Result<(), Status> {
    let postings = sqlx::query!(
        "SELECT id, journal_id FROM carryover_postings WHERE transfer_id = $1 AND reversed_at IS NULL ORDER BY id FOR UPDATE", transfer,
    ).fetch_all(&mut **tx).await.map_err(read_error)?;
    if postings.is_empty() {
        return Ok(());
    }
    let actor = posting_actor(actor)?;
    let relations = resolve_accounting_relations_for_schema_id(tx, year.schema_id).await?;
    for posting in postings {
        let original = posting.journal_id;
        let description = format!("Reversal of opening: carry-forward journal {original}");
        let journal = create_opening_journal(tx, &relations, year, &description).await?;
        let ids: Vec<i64> = sqlx::query_scalar!(
            "INSERT INTO journal_lines (schema_id, journal_book_id, line_number, account_ref, side, amount,
                                        description, original_currency, original_amount, conversion_evidence_id,
                                        conversion_table_definition_id, posting_date)
             SELECT schema_id, $2, line_number, account_ref,
                    CASE side WHEN 'debit' THEN 'credit' ELSE 'debit' END,
                    amount, $3, original_currency, original_amount, conversion_evidence_id, conversion_table_definition_id, posting_date
             FROM journal_lines WHERE journal_book_id = $1 AND schema_id = $4 AND NOT deleted RETURNING id",
            original, journal, description, relations.schema_id(),
        ).fetch_all(&mut **tx).await.map_err(write_error)?;
        finish_opening_journal(tx, &relations, journal, &ids, actor).await?;
        sqlx::query!("UPDATE carryover_postings SET reversal_journal_id = $2, reversed_at = CURRENT_TIMESTAMP, reversed_by = $3 WHERE id = $1",
            posting.id, journal, actor).execute(&mut **tx).await.map_err(write_error)?;
    }
    Ok(())
}

pub(crate) async fn ensure_not_generated(
    tx: &mut Transaction<'_, Postgres>, schema: i64, journal: i64,
) -> Result<(), Status> {
    if !super::enabled(tx, schema).await? { return Ok(()); }
    let generated: bool = sqlx::query_scalar!(
        r#"SELECT EXISTS (SELECT 1 FROM carryover_postings WHERE schema_id = $1 AND (journal_id = $2 OR reversal_journal_id = $2)) AS "exists!""#, schema, journal,
    ).fetch_one(&mut **tx).await.map_err(read_error)?;
    if generated {
        return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-f0299536e098"));
    }
    Ok(())
}

/// Stores what every transfer reading `period_id` carries, now that the year
/// has closed. A transfer that cannot be calculated keeps nothing stored, so
/// its own year shows the problem instead of blocking this close.
pub(crate) async fn store_after_close(
    tx: &mut Transaction<'_, Postgres>,
    period_id: i64,
    actor: Uuid,
) -> Result<(), Status> {
    let period = load_period_context(tx, period_id).await?;
    if !super::enabled(tx, period.schema_id).await? { return Ok(()); }
    let actor = Some(actor);
    let schemas: Vec<i64> = sqlx::query_scalar!(
        "SELECT DISTINCT schema_id FROM carryovers WHERE source_period_id = $1 AND deleted = FALSE",
        period_id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(read_error)?;
    for schema_id in schemas {
        if !super::enabled(tx, schema_id).await? { continue; }
        let Some(year) = profile_year(tx, schema_id).await? else {
            continue;
        };
        sqlx::query("SAVEPOINT carry_forward_store")
            .execute(&mut **tx)
            .await
            .map_err(write_error)?;
        let stored = match load_transfers(tx, schema_id, &year.profile_name, &year).await {
            Ok(transfers) => store(tx, &year, &transfers, actor).await,
            Err(error) => Err(error),
        };
        match stored {
            Ok(()) => {
                sqlx::query("RELEASE SAVEPOINT carry_forward_store")
                    .execute(&mut **tx)
                    .await
                    .map_err(write_error)?;
            }
            // The transfer itself can be right, so the year must not close without it.
            Err(error) if crate::tables_data::retry::is_passing_failure(&error) => return Err(error),
            Err(error) => {
                sqlx::query("ROLLBACK TO SAVEPOINT carry_forward_store")
                    .execute(&mut **tx)
                    .await
                    .map_err(write_error)?;
                tracing::warn!(
                    "Carry-forward of profile {} could not be stored: {}",
                    year.profile_name,
                    error.message()
                );
            }
        }
    }
    Ok(())
}

/// Removes what every transfer reading `period_id` stored at its close, now
/// that the year is open again, so the years it opens calculate live until it
/// closes once more.
pub(crate) async fn clear_after_reopen(
    tx: &mut Transaction<'_, Postgres>,
    period_id: i64,
    actor: Uuid,
) -> Result<(), Status> {
    let period = load_period_context(tx, period_id).await?;
    if !super::enabled(tx, period.schema_id).await? { return Ok(()); }
    let transfers = sqlx::query!("SELECT id, schema_id FROM carryovers WHERE source_period_id = $1",
        period_id).fetch_all(&mut **tx).await.map_err(read_error)?;
    for transfer in transfers {
        let schema_id = transfer.schema_id;
        if !super::enabled(tx, schema_id).await? { continue; }
        if let Some(year) = profile_year(tx, schema_id).await? {
            reverse_postings(tx, &year, transfer.id, Some(actor)).await?;
        }
    }
    sqlx::query!(
        r#"DELETE FROM carryover_allocations
           WHERE transfer_id IN (
               SELECT transfer.id FROM carryovers transfer
               JOIN schemas profile ON profile.id = transfer.schema_id
               JOIN profile_modules selection ON selection.scope_name = profile.name AND selection.module_id = 'carry_manual'
               WHERE transfer.source_period_id = $1)"#,
        period_id,
    )
    .execute(&mut **tx)
    .await
    .map_err(write_error)?;
    Ok(())
}

/// Locks the financial year whose carry-forward tables are about to change.
async fn guard_change(tx: &mut Transaction<'_, Postgres>, schema_id: i64) -> Result<(), Status> {
    crate::modules::accounting::periods::lifecycle::lock_schema_periods_shared(tx, schema_id).await?;
    crate::modules::accounting::periods::lifecycle::ensure_profile_unapproved(tx, schema_id, "changed").await?;
    let year = profile_year(tx, schema_id).await?.ok_or_else(|| {
        crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-07c006fa5a0c",
        )
    })?;
    lock_carry_forward_rules(tx, year.id).await?;
    crate::modules::accounting::periods::closing::ensure_openings_mutable(tx, year.id).await?;
    ensure_target_is_mutable(&year)
}

fn blank(value: Option<&Cell>) -> bool {
    match value {
        None | Some(Cell::Empty) => true,
        Some(Cell::Text(text)) => text.trim().is_empty(),
        _ => false,
    }
}

/// Normalizes input before a carry-forward row is written: a new transfer
/// reads the year's configured predecessor unless another one is given.
pub(crate) async fn row_input(
    connection: &mut sqlx::PgConnection,
    table_name: &str,
    schema_id: i64,
    mutation: RowMutation,
    data: &mut PhysicalRow<Cell>,
) -> Result<(), Status> {
    if table_name == TRANSFERS
        && mutation == RowMutation::Insert
        && blank(data.get("source_period_id"))
    {
        let previous: Option<Option<i64>> = sqlx::query_scalar!(
            "SELECT previous_period_id FROM periods WHERE schema_id = $1 AND financial_year_id IS NULL",
            schema_id,
        )
        .fetch_optional(&mut *connection)
        .await
        .map_err(read_error)?;
        if let Some(Some(previous)) = previous {
            data.insert("source_period_id".into(), Cell::Integer(previous));
        }
    }
    Ok(())
}

/// Row hook of the carry-forward tables the accountant edits.
pub(crate) async fn row<O>(
    tx: &mut Transaction<'_, Postgres>,
    phase: RowPhase,
    context: &RowContext<'_, O>,
) -> Result<(), Status> {
    match phase {
        RowPhase::BeforeWrite => guard_change(tx, context.table.schema_id).await,
        RowPhase::AfterWrite => refresh(tx, context.table.schema_id, context.actor_id).await,
    }
}

fn path_text(path: &AccountNumber) -> Result<String, Status> {
    external_account(path.clone())
}

fn report_allocation(
    transfer: &Transfer,
    allocation: &Allocation,
) -> Result<CarryForwardAllocation, Status> {
    let (denomination_currency, quantity) = match &allocation.quantity {
        Some(quantity) => (
            quantity.currency().iso_alpha_code.to_owned(),
            Some(money_to_proto(quantity)),
        ),
        None => (String::new(), None),
    };
    Ok(CarryForwardAllocation {
        journal_id: 0,
        transfer_id: transfer.id,
        is_counter: allocation.is_counter,
        line_id: allocation.line_id,
        line_label: transfer
            .lines
            .iter()
            .find(|line| line.id == allocation.line_id)
            .and_then(|line| line.label.clone())
            .unwrap_or_default(),
        source_account: allocation
            .source
            .as_ref()
            .map(path_text)
            .transpose()?
            .unwrap_or_default(),
        source_amount: allocation
            .source_amount
            .map(|amount| money_to_proto(&amount)),
        share: allocation
            .share
            .as_ref()
            .map(|share| format_decimal(share))
            .unwrap_or_default(),
        target_account: path_text(&allocation.target)?,
        amount: Some(money_to_proto(&allocation.amount)),
        denomination_currency,
        quantity,
    })
}

fn report_problem(transfer_id: i64, problem: &Problem) -> Result<CarryForwardProblem, Status> {
    let mut report = CarryForwardProblem {
        transfer_id,
        ..Default::default()
    };
    let (kind, account) = match problem {
        Problem::Unbalanced { difference } => {
            report.amount = Some(money_to_proto(difference));
            (CarryForwardProblemKind::Unbalanced, None)
        }
        Problem::LeftBehind {
            account,
            amount,
            quantity,
        } => {
            report.amount = Some(common::iso_money::money_to_proto(amount));
            if let Some(quantity) = quantity {
                report.denomination_currency = quantity.currency().iso_alpha_code.to_owned();
                report.quantity = Some(money_to_proto(quantity));
            }
            (CarryForwardProblemKind::LeftBehind, Some(account))
        }
        Problem::UsedTwice {
            account,
            amount,
            line_ids,
        } => {
            report.amount = Some(common::iso_money::money_to_proto(amount));
            report.line_ids = line_ids.clone();
            (CarryForwardProblemKind::UsedTwice, Some(account))
        }
        Problem::RestConflict { account, line_ids } => {
            report.line_ids = line_ids.clone();
            (CarryForwardProblemKind::RestConflict, Some(account))
        }
        Problem::MissingTarget { line_id, target } => {
            report.line_ids = vec![*line_id];
            (CarryForwardProblemKind::MissingTarget, Some(target))
        }
        Problem::QuantityNotCarried {
            line_id,
            account,
            quantity,
        } => {
            report.line_ids = vec![*line_id];
            report.denomination_currency = quantity.currency().iso_alpha_code.to_owned();
            report.quantity = Some(money_to_proto(quantity));
            (CarryForwardProblemKind::QuantityNotCarried, Some(account))
        }
        Problem::FixedFromZero { line_id } => {
            report.line_ids = vec![*line_id];
            (CarryForwardProblemKind::FixedFromZero, None)
        }
        Problem::MatchesNothing { line_id } => {
            report.line_ids = vec![*line_id];
            (CarryForwardProblemKind::MatchesNothing, None)
        }
    };
    report.kind = kind.into();
    report.account = account
        .map(|path| path_text(path))
        .transpose()?
        .unwrap_or_default();
    Ok(report)
}

fn report_accounts(evaluation: &Evaluation) -> Result<Vec<CarryForwardSourceAccount>, Status> {
    evaluation
        .records
        .iter()
        .enumerate()
        .map(|(index, record)| {
            let foreign = !record.quantity.is_zero();
            Ok(CarryForwardSourceAccount {
                account: path_text(&record.account)?,
                balance: Some(money_to_proto(&record.amount)),
                converted: Some(money_to_proto(&record.converted)),
                taken: Some(money_to_proto(&evaluation.taken[index])),
                denomination_currency: if foreign {
                    record.denomination.clone()
                } else {
                    String::new()
                },
                quantity: foreign.then(|| money_to_proto(&record.quantity)),
                taken_quantity: foreign.then(|| money_to_proto(&evaluation.taken_quantity[index])),
            })
        })
        .collect()
}

async fn carry_forward_report(
    tx: &mut Transaction<'_, Postgres>,
    year: &PeriodContext,
) -> Result<ListCarryForwardResponse, Status> {
    let transfers = load_transfers(tx, year.schema_id, &year.profile_name, year).await?;
    let denominations = load_account_denomination_currencies(tx, year).await?;
    let mut response = ListCarryForwardResponse {
        target_period_id: year.id,
        currency: year.currency.clone(),
        ..Default::default()
    };
    let mut total = zero_money(&year.currency)?;
    for transfer in &transfers {
        let source_period = match transfer.source_period_id {
            Some(source_id) => Some(load_period_context(tx, source_id).await?),
            None => None,
        };
        let live = evaluate_live(tx, transfer, year, &denominations).await?;
        let stored = stored_allocations(tx, transfer, &year.currency).await?;
        let allocations = stored
            .as_ref()
            .map(|(allocations, _)| allocations)
            .unwrap_or(&live.allocations);
        let difference = posting_difference(allocations, &year.currency)?;
        if transfer.source_period_id.is_some() && !difference.is_zero() {
            response.problems.push(report_problem(transfer.id, &Problem::Unbalanced { difference })?);
        }
        let postings = sqlx::query!(
            "SELECT line_id, journal_id FROM carryover_postings WHERE transfer_id = $1 AND reversed_at IS NULL", transfer.id,
        ).fetch_all(&mut **tx).await.map_err(read_error)?;
        for allocation in allocations {
            add(&mut total, allocation.amount)?;
            let mut report = report_allocation(transfer, allocation)?;
            let posting_line = transfer.lines.iter()
                .find(|line| line.id == allocation.line_id)
                .and_then(|line| line.counter_account.as_ref().map(|_| line.id));
            report.journal_id = postings.iter()
                .find(|posting| posting.line_id == posting_line)
                .map(|posting| posting.journal_id).unwrap_or_default();
            response.allocations.push(report);
        }
        for problem in &live.problems {
            response
                .problems
                .push(report_problem(transfer.id, problem)?);
        }
        response.sources.push(CarryForwardSource {
            transfer_id: transfer.id,
            source_period_id: transfer.source_period_id.unwrap_or_default(),
            source_profile_name: source_period
                .as_ref()
                .map(|period| period.profile_name.clone())
                .unwrap_or_default(),
            status: match &source_period {
                Some(period) if period.status != PeriodStatus::Closed => {
                    OpeningBalanceStatus::Provisional
                }
                _ => OpeningBalanceStatus::Final,
            }
            .into(),
            conversion_rate: transfer
                .rate
                .map(|rate| format_decimal(&rate))
                .unwrap_or_default(),
            stored_at: stored
                .as_ref()
                .map(|(_, at)| at.to_string())
                .unwrap_or_default(),
            accounts: report_accounts(&live)?,
        });
    }
    response.opening_total = Some(money_to_proto(&total));
    Ok(response)
}

pub async fn list_carry_forward(
    db_pool: &PgPool,
    request: ListCarryForwardRequest,
) -> Result<ListCarryForwardResponse, Status> {
    validate_period_id(request.target_period_id)?;
    crate::modules::accounting::require_enabled_anywhere(db_pool).await?;
    let mut tx = db_pool.begin().await.map_err(internal_start)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await
        .map_err(internal_start)?;
    let year_id =
        crate::modules::accounting::periods::closing::opening_period_id(&mut tx, request.target_period_id).await?;
    let year = load_period_context(&mut tx, year_id).await?;
    crate::capabilities::for_schema_on(&mut *tx, year.schema_id).await?.require_modules(&[super::ID])?;
    // A period inside a year opens from the one before it, not from transfers.
    let report = if profile_year(&mut tx, year.schema_id)
        .await?
        .is_some_and(|annual| annual.id == year.id)
    {
        carry_forward_report(&mut tx, &year).await?
    } else {
        ListCarryForwardResponse {
            target_period_id: year.id,
            currency: year.currency.clone(),
            ..Default::default()
        }
    };
    tx.commit().await.map_err(internal_commit)?;
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn path(numbers: &[&str]) -> AccountNumber {
        AccountNumber::parse(&numbers.concat()).unwrap()
    }

    fn d(value: i64) -> IsoMoney {
        money_from_decimal(Decimal::from(value), "EUR").unwrap()
    }

    fn cents(value: i64) -> IsoMoney {
        money_from_decimal(Decimal::new(value, 2), "EUR").unwrap()
    }

    fn record(account: &[&str], amount: i64) -> Record {
        Record {
            account: path(account),
            amount: d(amount),
            converted: d(amount),
            denomination: "EUR".into(),
            quantity: money_from_decimal(Decimal::ZERO, "EUR").unwrap(),
            class: None,
        }
    }

    fn classed(account: &[&str], amount: i64, class: StatementClass) -> Record {
        Record {
            class: Some(class),
            ..record(account, amount)
        }
    }

    fn under(account: &[&str]) -> Condition {
        Condition {
            operator: Operator::Under,
            test: Test::Account(path(account)),
        }
    }

    fn class(class: StatementClass) -> Condition {
        Condition {
            operator: Operator::Is,
            test: Test::Class(class),
        }
    }

    fn read(
        id: i64,
        conditions: Vec<Condition>,
        group_by: GroupBy,
        take: Take,
        when: When,
        target: Target,
    ) -> Line {
        Line {
            id,
            label: None,
            counter_account: None,
            body: Body::Read {
                reader: LineReader::Query(Query {
                    conditions,
                    group_by,
                    target,
                }),
                take,
                when,
            },
        }
    }

    fn all_to(id: i64, account: &[&str], target: &[&str]) -> Line {
        read(
            id,
            vec![under(account)],
            GroupBy::Total,
            Take::All,
            When::Any,
            Target::Fixed(path(target)),
        )
    }

    fn typed(id: i64, amount: i64, quantity: Option<i64>, target: &[&str]) -> Line {
        Line {
            id,
            label: None,
            counter_account: None,
            body: Body::Typed {
                amount: d(amount),
                quantity: quantity
                    .map(|quantity| money_from_decimal(Decimal::from(quantity), "CZK").unwrap()),
                target: path(target),
            },
        }
    }

    fn eur(targets: &[&[&str]]) -> BTreeMap<AccountNumber, String> {
        targets
            .iter()
            .map(|target| (path(target), "EUR".to_string()))
            .collect()
    }

    fn landed(evaluation: &Evaluation) -> Vec<(i64, AccountNumber, IsoMoney)> {
        evaluation
            .allocations
            .iter()
            .map(|allocation| {
                (
                    allocation.line_id,
                    allocation.target.clone(),
                    allocation.amount,
                )
            })
            .collect()
    }

    #[test]
    fn posting_difference_is_exact_and_reported_as_money() {
        let mut result = evaluate(
            &[typed(1, 100, None, &["211"]), typed(2, -99, None, &["701"])],
            Vec::new(), "EUR", &eur(&[&["211"], &["701"]]),
        ).unwrap();
        assert_eq!(posting_difference(&result.allocations, "EUR").unwrap(), d(1));
        result.allocations[1].amount = money_from_decimal(Decimal::new(-9999, 2), "EUR").unwrap();
        let difference = posting_difference(&result.allocations, "EUR").unwrap();
        assert_eq!(difference, cents(1));
        let report = report_problem(7, &Problem::Unbalanced { difference }).unwrap();
        assert_eq!(report.kind, i32::from(CarryForwardProblemKind::Unbalanced));
        assert_eq!(report.amount.unwrap(), money_to_proto(&cents(1)));
        result.allocations[1].amount = d(-100);
        assert!(posting_difference(&result.allocations, "EUR").unwrap().is_zero());
    }

    #[test]
    fn counter_rows_are_separate_for_each_allocation() {
        let mut line = read(1, vec![under(&["2"])], GroupBy::Account,
            Take::All, When::Any, Target::Same);
        line.counter_account = Some(path(&["701"]));
        let result = evaluate(&[line], vec![record(&["221"], 1000), record(&["211"], 200)],
            "EUR", &eur(&[&["221"], &["211"], &["701"]])).unwrap();
        assert_eq!(landed(&result), vec![
            (1, path(&["221"]), d(1000)), (1, path(&["701"]), d(-1000)),
            (1, path(&["211"]), d(200)), (1, path(&["701"]), d(-200)),
        ]);
        assert_eq!(result.allocations.iter().map(|row| row.is_counter).collect::<Vec<_>>(),
            vec![false, true, false, true]);
        assert!(result.allocations.iter().filter(|row| row.is_counter).all(|row| row.quantity.is_none()));
        assert!(result.problems.is_empty());
    }

    #[test]
    fn typed_line_produces_a_counter_row() {
        let mut line = typed(1, 100, None, &["211"]);
        line.counter_account = Some(path(&["701"]));
        let result = evaluate(&[line], Vec::new(), "EUR", &eur(&[&["211"], &["701"]])).unwrap();
        assert_eq!(landed(&result), vec![(1, path(&["211"]), d(100)), (1, path(&["701"]), d(-100))]);
        assert!(result.allocations[1].is_counter);
        assert!(result.allocations[1].source.is_none());
    }

    #[test]
    fn counter_rows_do_not_change_source_consumption_or_rest() {
        let targets = eur(&[&["221"], &["211"], &["701"]]);
        for take in [Take::Percent(Decimal::from(50)), Take::Percent(Decimal::from(150))] {
            let mut lines = vec![read(1, vec![under(&["221"])], GroupBy::Account,
                take, When::Any, Target::Same)];
            let records = vec![record(&["221"], 1000), record(&["701"], 200)];
            let plain = evaluate(&lines, records.clone(), "EUR", &targets).unwrap();
            lines[0].counter_account = Some(path(&["701"]));
            let countered = evaluate(&lines, records, "EUR", &targets).unwrap();
            assert_eq!(plain.problems, countered.problems);
            assert_eq!(plain.taken, countered.taken);
            assert_eq!(plain.taken_share, countered.taken_share);
            assert_eq!(plain.takers, countered.takers);
        }
        let mut lines = vec![
            read(1, vec![under(&["221"])], GroupBy::Account,
                Take::Percent(Decimal::from(50)), When::Any, Target::Same),
            read(2, vec![under(&["221"])], GroupBy::Account,
                Take::Rest, When::Any, Target::Same),
        ];
        let plain = evaluate(&lines, vec![record(&["221"], 1000)], "EUR", &targets).unwrap();
        lines[0].counter_account = Some(path(&["701"]));
        let countered = evaluate(&lines, vec![record(&["221"], 1000)], "EUR", &targets).unwrap();
        assert_eq!(plain.problems, countered.problems);
        assert_eq!(plain.allocations, countered.allocations.into_iter().filter(|row| !row.is_counter).collect::<Vec<_>>());
    }

    #[test]
    fn foreign_currency_counter_account_is_rejected() {
        let mut line = row("all", None, "fixed", Some(&["211"]), None);
        line.counter_account = Some(path(&["701"]));
        let mut targets = eur(&[&["211"]]);
        targets.insert(path(&["701"]), "CZK".into());
        let error = parse_line(line, vec![under(&["221"])], "EUR", &targets).unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert!(error.message().contains("counter account must be kept in the accounting currency EUR"));
    }

    #[test]
    fn missing_counter_account_is_reported_as_a_missing_target() {
        let mut line = typed(1, 100, None, &["211"]);
        line.counter_account = Some(path(&["701"]));
        let result = evaluate(&[line], Vec::new(), "EUR", &eur(&[&["211"]])).unwrap();
        assert_eq!(result.problems, vec![Problem::MissingTarget { line_id: 1, target: path(&["701"]) }]);
        assert_eq!(result.allocations.len(), 1);
    }

    #[test]
    fn prefix_conditions_include_exact_and_longer_numbers_without_definitions_for_prefixes() {
        let query = Query {
            conditions: vec![under(&["221"])],
            group_by: GroupBy::Total,
            target: Target::Fixed(path(&["315"])),
        };
        for (number, expected) in [("221", true), ("2211", true), ("2212", true), ("222", false)] {
            assert_eq!(query.matches(&record(&[number], 10)), expected);
        }
        let exact = Condition { operator: Operator::Is, test: Test::Account(path(&["221"])) };
        assert!(exact.holds(&record(&["221"], 10)));
        assert!(!exact.holds(&record(&["2211"], 10)));
        let evaluation = evaluate(
            &[all_to(1, &["22"], &["315"])],
            vec![record(&["221"], 10), record(&["2211"], 20), record(&["222"], 30)],
            "EUR",
            &eur(&[&["315"]]),
        ).unwrap();
        assert_eq!(landed(&evaluation).iter().map(|(_, _, amount)| *amount.amount()).sum::<Decimal>(), Decimal::from(60));
    }

    #[test]
    fn classes_belong_to_exact_definitions() {
        let classes = Classes(BTreeMap::from([(path(&["311"]), StatementClass::Assets)]));
        assert_eq!(classes.of(&path(&["311"])), Some(StatementClass::Assets));
        assert_eq!(classes.of(&path(&["31101"])), None);
    }

    #[test]
    fn rewriting_preserves_digit_suffix_and_leading_zeros() {
        let query = Query {
            conditions: vec![under(&["01"])],
            group_by: GroupBy::Account,
            target: Target::Rewrite { from: path(&["01"]), to: path(&["003"]) },
        };
        assert_eq!(query.target_of(&record(&["0134"], 10)).unwrap(), Some(path(&["00334"])));
        assert_eq!(query.target_of(&record(&["01"], 10)).unwrap(), Some(path(&["003"])));
        assert_eq!(query.precision(&record(&["0134"], 10)), 2);
        let invalid = Query {
            target: Target::Rewrite { from: path(&["01"]), to: path(&["12345678901234567890123456789012"]) },
            ..query
        };
        assert_eq!(invalid.target_of(&record(&["0134"], 10)).unwrap_err().code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn conditions_on_one_attribute_are_alternatives_and_not_excludes() {
        let query = Query {
            conditions: vec![
                under(&["311"]),
                under(&["315"]),
                Condition {
                    operator: Operator::Not,
                    test: Test::Account(path(&["311", "09"])),
                },
                Condition {
                    operator: Operator::Is,
                    test: Test::Side(Side::Debit),
                },
            ],
            group_by: GroupBy::Account,
            target: Target::Same,
        };
        let records = [
            record(&["311", "01"], 100),
            record(&["315"], 50),
            record(&["311", "09"], 70),
            record(&["311", "02"], -20),
            record(&["321"], 10),
        ];
        let matched = records
            .iter()
            .map(|record| query.matches(record))
            .collect::<Vec<_>>();
        assert_eq!(matched, vec![true, true, false, false, false]);
    }

    #[test]
    fn a_split_takes_fixed_and_percent_parts_and_the_rest_takes_rounding() {
        let lines = [
            read(
                1,
                vec![under(&["311"])],
                GroupBy::Total,
                Take::Fixed(d(600)),
                When::Any,
                Target::Fixed(path(&["311", "01"])),
            ),
            read(
                2,
                vec![under(&["311"])],
                GroupBy::Total,
                Take::Percent(Decimal::from(33)),
                When::Any,
                Target::Fixed(path(&["311", "02"])),
            ),
            read(
                3,
                vec![under(&["311"])],
                GroupBy::Total,
                Take::Rest,
                When::Any,
                Target::Fixed(path(&["311", "03"])),
            ),
        ];
        let targets = eur(&[&["311", "01"], &["311", "02"], &["311", "03"]]);

        let evaluation = evaluate(&lines, vec![record(&["311"], 1001)], "EUR", &targets).unwrap();

        assert_eq!(
            landed(&evaluation),
            vec![
                (1, path(&["311", "01"]), d(600)),
                (2, path(&["311", "02"]), cents(33033)),
                (3, path(&["311", "03"]), cents(7067)),
            ]
        );
        assert!(evaluation.problems.is_empty());
    }

    #[test]
    fn native_allocation_preserves_three_cents_across_two_half_lines() {
        let lines = [
            read(
                1,
                vec![under(&["311"])],
                GroupBy::Total,
                Take::Percent(Decimal::from(50)),
                When::Any,
                Target::Fixed(path(&["315"])),
            ),
            read(
                2,
                vec![under(&["311"])],
                GroupBy::Total,
                Take::Percent(Decimal::from(50)),
                When::Any,
                Target::Fixed(path(&["316"])),
            ),
        ];
        for sign in [Decimal::ONE, Decimal::NEGATIVE_ONE] {
            let money = cents(3).mul(sign).unwrap();
            let source = Record {
                amount: money,
                converted: money,
                ..record(&["311"], 0)
            };
            let evaluation =
                evaluate(&lines, vec![source], "EUR", &eur(&[&["315"], &["316"]])).unwrap();
            let native = money.allocate(vec![1, 1]).unwrap();
            assert_eq!(
                evaluation
                    .allocations
                    .iter()
                    .map(|allocation| allocation.amount)
                    .collect::<Vec<_>>(),
                native
            );
            assert!(evaluation.problems.is_empty());
        }
    }

    #[test]
    fn fixed_group_allocation_preserves_its_amount_and_source_totals() {
        let lines = [
            read(
                1,
                vec![under(&["311"])],
                GroupBy::Total,
                Take::Fixed(cents(1)),
                When::Any,
                Target::Fixed(path(&["315"])),
            ),
            read(
                2,
                vec![under(&["311"])],
                GroupBy::Total,
                Take::Rest,
                When::Any,
                Target::Same,
            ),
        ];
        let cent = cents(1);
        let sources = ["01", "02"]
            .into_iter()
            .map(|leaf| Record {
                amount: cent,
                converted: cent,
                ..record(&["311", leaf], 0)
            })
            .collect();
        let evaluation = evaluate(
            &lines,
            sources,
            "EUR",
            &eur(&[&["315"], &["311", "01"], &["311", "02"]]),
        )
        .unwrap();
        assert_eq!(
            evaluation
                .allocations
                .iter()
                .filter(|allocation| allocation.line_id == 1)
                .map(|allocation| allocation.amount)
                .try_fold(zero_money("EUR").unwrap(), |total, amount| total.add(amount))
                .unwrap(),
            cents(1)
        );
        assert!(evaluation.problems.is_empty());
    }

    #[test]
    fn native_group_percentages_preserve_source_and_line_totals() {
        let lines = [
            read(
                1,
                vec![under(&["311"])],
                GroupBy::Total,
                Take::Percent(Decimal::from(50)),
                When::Any,
                Target::Fixed(path(&["315"])),
            ),
            read(
                2,
                vec![under(&["311"])],
                GroupBy::Total,
                Take::Percent(Decimal::from(50)),
                When::Any,
                Target::Fixed(path(&["316"])),
            ),
        ];
        for sign in [Decimal::ONE, Decimal::NEGATIVE_ONE] {
            let cent = cents(1).mul(sign).unwrap();
            let sources = ["01", "02", "03"]
                .into_iter()
                .map(|leaf| Record {
                    amount: cent,
                    converted: cent,
                    ..record(&["311", leaf], 0)
                })
                .collect();
            let evaluation = evaluate(&lines, sources, "EUR", &eur(&[&["315"], &["316"]])).unwrap();
            let native = cent.mul(Decimal::from(3)).unwrap().allocate(vec![1, 1]).unwrap();
            for (line_id, wanted) in [1, 2].into_iter().zip(native) {
                assert_eq!(
                    evaluation
                        .allocations
                        .iter()
                        .filter(|allocation| allocation.line_id == line_id)
                        .map(|allocation| allocation.amount)
                        .try_fold(zero_money("EUR").unwrap(), |total, amount| total.add(amount))
                        .unwrap(),
                    wanted
                );
            }
            assert!(evaluation.problems.is_empty());
        }
    }

    #[test]
    fn native_fixed_lines_preserve_each_fixed_total_and_foreign_quantity() {
        let lines = [
            read(
                1,
                vec![under(&["311"])],
                GroupBy::Total,
                Take::Fixed(cents(1)),
                When::Any,
                Target::Fixed(path(&["315"])),
            ),
            read(
                2,
                vec![under(&["311"])],
                GroupBy::Total,
                Take::Fixed(cents(1)),
                When::Any,
                Target::Fixed(path(&["316"])),
            ),
        ];
        let cent = cents(1);
        let sources = ["01", "02"]
            .into_iter()
            .map(|leaf| Record {
                amount: cent,
                converted: cent,
                denomination: "CZK".into(),
                quantity: money_from_decimal(Decimal::from(100), "CZK").unwrap(),
                ..record(&["311", leaf], 0)
            })
            .collect();
        let denominations = BTreeMap::from([
            (path(&["315"]), "CZK".into()),
            (path(&["316"]), "CZK".into()),
        ]);
        let evaluation = evaluate(&lines, sources, "EUR", &denominations).unwrap();
        for line_id in [1, 2] {
            let allocations = evaluation
                .allocations
                .iter()
                .filter(|allocation| allocation.line_id == line_id)
                .collect::<Vec<_>>();
            assert_eq!(
                allocations
                    .iter()
                    .map(|allocation| allocation.amount)
                    .try_fold(zero_money("EUR").unwrap(), |total, amount| total.add(amount))
                    .unwrap(),
                cents(1)
            );
            assert_eq!(
                allocations
                    .iter()
                    .map(|allocation| allocation.quantity.unwrap())
                    .try_fold(zero_money("CZK").unwrap(), |total, amount| total.add(amount))
                    .unwrap(),
                money_from_decimal(Decimal::from(100), "CZK").unwrap()
            );
        }
        assert!(evaluation.problems.is_empty());
    }

    #[test]
    fn native_percentage_rounding_does_not_change_a_fixed_amount() {
        let lines = [
            read(
                1,
                vec![under(&["311"])],
                GroupBy::Total,
                Take::Fixed(cents(1)),
                When::Any,
                Target::Fixed(path(&["315"])),
            ),
            read(
                2,
                vec![under(&["311"])],
                GroupBy::Total,
                Take::Percent(Decimal::from(25)),
                When::Any,
                Target::Fixed(path(&["316"])),
            ),
            read(
                3,
                vec![under(&["311"])],
                GroupBy::Total,
                Take::Rest,
                When::Any,
                Target::Fixed(path(&["317"])),
            ),
        ];
        let money = cents(3);
        let source = Record {
            amount: money,
            converted: money,
            ..record(&["311"], 0)
        };
        let evaluation = evaluate(
            &lines,
            vec![source],
            "EUR",
            &eur(&[&["315"], &["316"], &["317"]]),
        )
        .unwrap();
        assert_eq!(
            landed(&evaluation),
            vec![
                (1, path(&["315"]), cents(1)),
                (2, path(&["316"]), cents(1)),
                (3, path(&["317"]), cents(1))
            ]
        );
        assert!(evaluation.problems.is_empty());
    }

    #[test]
    fn native_percentages_preserve_a_group_with_a_zero_net_balance() {
        let lines = [
            read(
                1,
                vec![under(&["311"])],
                GroupBy::Total,
                Take::Percent(Decimal::from(50)),
                When::Any,
                Target::Fixed(path(&["315"])),
            ),
            read(
                2,
                vec![under(&["311"])],
                GroupBy::Total,
                Take::Percent(Decimal::from(50)),
                When::Any,
                Target::Fixed(path(&["316"])),
            ),
        ];
        let evaluation = evaluate(
            &lines,
            vec![record(&["311", "01"], 100), record(&["311", "02"], -100)],
            "EUR",
            &eur(&[&["315"], &["316"]]),
        )
        .unwrap();
        assert_eq!(
            evaluation.taken,
            vec![d(100), d(-100)]
        );
        assert!(evaluation.problems.is_empty());
    }

    #[test]
    fn a_fixed_part_follows_the_sign_of_a_credit_value() {
        let lines = [
            read(
                1,
                vec![under(&["321"])],
                GroupBy::Total,
                Take::Fixed(d(300)),
                When::Any,
                Target::Fixed(path(&["321", "01"])),
            ),
            read(
                2,
                vec![under(&["321"])],
                GroupBy::Total,
                Take::Rest,
                When::Any,
                Target::Fixed(path(&["321", "02"])),
            ),
        ];

        let evaluation = evaluate(
            &lines,
            vec![record(&["321"], -1000)],
            "EUR",
            &eur(&[&["321", "01"], &["321", "02"]]),
        )
        .unwrap();

        assert_eq!(
            landed(&evaluation),
            vec![
                (1, path(&["321", "01"]), d(-300)),
                (2, path(&["321", "02"]), d(-700))
            ]
        );
    }

    #[test]
    fn the_legal_default_carries_the_balance_sheet_by_path_and_the_result_to_431() {
        let lines = [
            read(
                1,
                vec![
                    class(StatementClass::Assets),
                    class(StatementClass::EquityAndLiabilities),
                ],
                GroupBy::Account,
                Take::Rest,
                When::Any,
                Target::Same,
            ),
            read(
                2,
                vec![
                    class(StatementClass::Expenses),
                    class(StatementClass::Revenue),
                ],
                GroupBy::Total,
                Take::All,
                When::Any,
                Target::Fixed(path(&["431"])),
            ),
        ];
        let records = vec![
            classed(&["211"], 1000, StatementClass::Assets),
            classed(&["411"], -500, StatementClass::EquityAndLiabilities),
            classed(&["501"], 900, StatementClass::Expenses),
            classed(&["602"], -1400, StatementClass::Revenue),
        ];

        let evaluation = evaluate(
            &lines,
            records,
            "EUR",
            &eur(&[&["211"], &["411"], &["431"]]),
        )
        .unwrap();

        assert_eq!(
            landed(&evaluation),
            vec![
                (2, path(&["431"]), d(900)),
                (2, path(&["431"]), d(-1400)),
                (1, path(&["211"]), d(1000)),
                (1, path(&["411"]), d(-500)),
            ]
        );
        assert!(evaluation.problems.is_empty());
    }

    #[test]
    fn profit_and_loss_go_to_different_accounts_by_sign() {
        let result = |id, when, target: &[&str]| {
            read(
                id,
                vec![
                    class(StatementClass::Expenses),
                    class(StatementClass::Revenue),
                ],
                GroupBy::Total,
                Take::All,
                when,
                Target::Fixed(path(target)),
            )
        };
        let lines = [
            result(1, When::Negative, &["428"]),
            result(2, When::Positive, &["429"]),
        ];
        let targets = eur(&[&["428"], &["429"]]);
        let year = |expenses, revenue| {
            vec![
                classed(&["501"], expenses, StatementClass::Expenses),
                classed(&["602"], revenue, StatementClass::Revenue),
            ]
        };

        let profit = evaluate(&lines, year(800, -1000), "EUR", &targets).unwrap();
        let loss = evaluate(&lines, year(1300, -1000), "EUR", &targets).unwrap();

        assert_eq!(
            landed(&profit),
            vec![(1, path(&["428"]), d(800)), (1, path(&["428"]), d(-1000))]
        );
        assert_eq!(
            landed(&loss),
            vec![(2, path(&["429"]), d(1300)), (2, path(&["429"]), d(-1000))]
        );
        assert!(profit.problems.is_empty() && loss.problems.is_empty());
    }

    #[test]
    fn overdrawn_bank_accounts_move_by_side_and_the_rest_keeps_its_path() {
        let lines = [
            read(
                1,
                vec![
                    under(&["221"]),
                    Condition {
                        operator: Operator::Is,
                        test: Test::Side(Side::Credit),
                    },
                ],
                GroupBy::Account,
                Take::All,
                When::Any,
                Target::Fixed(path(&["231"])),
            ),
            read(
                2,
                vec![under(&["221"])],
                GroupBy::Account,
                Take::Rest,
                When::Any,
                Target::Same,
            ),
        ];

        let evaluation = evaluate(
            &lines,
            vec![record(&["221", "01"], 500), record(&["221", "02"], -200)],
            "EUR",
            &eur(&[&["221", "01"], &["221", "02"], &["231"]]),
        )
        .unwrap();

        assert_eq!(
            landed(&evaluation),
            vec![
                (1, path(&["231"]), d(-200)),
                (2, path(&["221", "01"]), d(500))
            ]
        );
        assert!(evaluation.problems.is_empty());
    }

    #[test]
    fn a_rewrite_moves_a_tree_under_a_new_prefix() {
        let lines = [read(
            1,
            vec![under(&["311"])],
            GroupBy::Account,
            Take::All,
            When::Any,
            Target::Rewrite {
                from: path(&["311"]),
                to: path(&["315"]),
            },
        )];

        let evaluation = evaluate(
            &lines,
            vec![record(&["311", "01"], 40), record(&["311", "02"], 60)],
            "EUR",
            &eur(&[&["315", "01"], &["315", "02"]]),
        )
        .unwrap();

        assert_eq!(
            landed(&evaluation),
            vec![
                (1, path(&["315", "01"]), d(40)),
                (1, path(&["315", "02"]), d(60))
            ]
        );
    }

    #[test]
    fn the_most_precise_rest_line_takes_an_account_and_equal_ones_conflict() {
        let rest = |id, account: &[&str], target: &[&str]| {
            read(
                id,
                vec![under(account)],
                GroupBy::Total,
                Take::Rest,
                When::Any,
                Target::Fixed(path(target)),
            )
        };
        let targets = eur(&[&["311"], &["315"], &["399"]]);
        let records = || vec![record(&["311", "01"], 100), record(&["311", "02"], 50)];

        let precise = evaluate(
            &[
                rest(1, &["311"], &["311"]),
                rest(2, &["311", "01"], &["315"]),
            ],
            records(),
            "EUR",
            &targets,
        )
        .unwrap();
        let tied = evaluate(
            &[rest(1, &["311"], &["311"]), rest(2, &["311"], &["399"])],
            records(),
            "EUR",
            &targets,
        )
        .unwrap();

        assert_eq!(
            landed(&precise),
            vec![(1, path(&["311"]), d(50)), (2, path(&["315"]), d(100))]
        );
        assert!(precise.problems.is_empty());
        assert!(tied.allocations.is_empty());
        assert!(tied.problems.contains(&Problem::RestConflict {
            account: path(&["311", "01"]),
            line_ids: vec![1, 2]
        }));
        assert!(tied.problems.contains(&Problem::LeftBehind {
            account: path(&["311", "01"]),
            amount: d(100),
            quantity: None
        }));
    }

    #[test]
    fn accounts_without_a_line_are_left_behind_and_taken_twice_are_reported() {
        let lines = [
            all_to(1, &["311"], &["311"]),
            all_to(2, &["311", "01"], &["315"]),
        ];

        let evaluation = evaluate(
            &lines,
            vec![
                record(&["022"], 300),
                record(&["311"], 500),
                record(&["311", "01"], 200),
            ],
            "EUR",
            &eur(&[&["311"], &["315"]]),
        )
        .unwrap();

        assert_eq!(
            evaluation.problems,
            vec![
                Problem::LeftBehind {
                    account: path(&["022"]),
                    amount: d(300),
                    quantity: None
                },
                Problem::UsedTwice {
                    account: path(&["311", "01"]),
                    amount: d(200),
                    line_ids: vec![1, 2]
                },
            ]
        );
    }

    #[test]
    fn a_missing_target_is_reported_and_its_account_is_left_behind() {
        let evaluation = evaluate(
            &[all_to(1, &["311"], &["311"])],
            vec![record(&["311"], 100)],
            "EUR",
            &eur(&[]),
        )
        .unwrap();

        assert!(evaluation.allocations.is_empty());
        assert_eq!(
            evaluation.problems,
            vec![
                Problem::MissingTarget {
                    line_id: 1,
                    target: path(&["311"])
                },
                Problem::LeftBehind {
                    account: path(&["311"]),
                    amount: d(100),
                    quantity: None
                },
            ]
        );
    }

    #[test]
    fn a_line_that_reads_no_account_is_reported() {
        let evaluation = evaluate(
            &[all_to(1, &["999"], &["311"])],
            vec![record(&["311"], 100)],
            "EUR",
            &eur(&[&["311"]]),
        )
        .unwrap();

        assert!(
            evaluation
                .problems
                .contains(&Problem::MatchesNothing { line_id: 1 })
        );
    }

    #[test]
    fn a_conversion_rate_converts_read_amounts_but_not_typed_ones() {
        let mut source = SourceData::empty("CZK");
        source.direct.insert(
            path(&["211"]),
            money_from_decimal(Decimal::from(251_000), "CZK").unwrap(),
        );
        let read_records = records(&source, Some(Decimal::new(251, 1)), "EUR").unwrap();

        let evaluation = evaluate(
            &[all_to(1, &["211"], &["211"]), typed(2, 5, None, &["411"])],
            read_records,
            "EUR",
            &eur(&[&["211"], &["411"]]),
        )
        .unwrap();

        assert_eq!(
            landed(&evaluation),
            vec![(2, path(&["411"]), d(5)), (1, path(&["211"]), d(10_000))]
        );
        assert_eq!(
            evaluation.allocations[1].source_amount,
            Some(money_from_decimal(Decimal::from(251_000), "CZK").unwrap())
        );
    }

    #[test]
    fn foreign_quantities_follow_the_share_and_land_only_on_their_currency() {
        let foreign = Record {
            denomination: "CZK".into(),
            quantity: money_from_decimal(Decimal::from(25_000), "CZK").unwrap(),
            ..record(&["221"], 1000)
        };
        let lines = [
            read(
                1,
                vec![under(&["221"])],
                GroupBy::Total,
                Take::Percent(Decimal::from(40)),
                When::Any,
                Target::Fixed(path(&["221", "01"])),
            ),
            read(
                2,
                vec![under(&["221"])],
                GroupBy::Total,
                Take::Rest,
                When::Any,
                Target::Fixed(path(&["221", "02"])),
            ),
        ];
        let denominations = BTreeMap::from([
            (path(&["221", "01"]), "CZK".to_string()),
            (path(&["221", "02"]), "EUR".to_string()),
        ]);

        let evaluation = evaluate(&lines, vec![foreign], "EUR", &denominations).unwrap();

        assert_eq!(
            evaluation
                .allocations
                .iter()
                .map(|allocation| allocation.quantity.clone())
                .collect::<Vec<_>>(),
            vec![Some(money_from_decimal(Decimal::from(10_000), "CZK").unwrap()), None]
        );
        assert_eq!(
            evaluation.problems,
            vec![Problem::QuantityNotCarried {
                line_id: 2,
                account: path(&["221", "02"]),
                quantity: money_from_decimal(Decimal::from(15_000), "CZK").unwrap(),
            }]
        );
    }

    #[test]
    fn a_typed_quantity_needs_a_target_kept_in_a_foreign_currency() {
        let kept_in = BTreeMap::from([
            (path(&["211"]), "EUR".to_string()),
            (path(&["221", "01"]), "CZK".to_string()),
        ]);
        let accepted = evaluate(
            &[typed(1, 1000, Some(25_000), &["221", "01"])],
            Vec::new(),
            "EUR",
            &kept_in,
        )
        .unwrap();

        assert_eq!(
            accepted.allocations[0].quantity,
            Some(money_from_decimal(Decimal::from(25_000), "CZK").unwrap())
        );
        for (quantity, target) in [
            (Some(Decimal::from(500)), &["211"][..]),
            (None, &["221", "01"][..]),
        ] {
            let refused = LineRow {
                kind: "manual".into(),
                group_by: "total".into(),
                take_quantity: quantity,
                ..row("fixed", Some(Decimal::from(1000)), "fixed", Some(target), None)
            };
            let error = parse_line(refused, Vec::new(), "EUR", &kept_in).unwrap_err();
            assert_eq!(error.code(), tonic::Code::InvalidArgument);
        }
    }

    #[test]
    fn typed_amounts_finer_than_their_currency_are_refused() {
        let kept_in = BTreeMap::from([
            (path(&["211"]), "EUR".to_string()),
            (path(&["221", "01"]), "JPY".to_string()),
        ]);
        let manual = |amount, quantity, target: &[&str]| LineRow {
            kind: "manual".into(),
            group_by: "total".into(),
            take_quantity: quantity,
            ..row("fixed", Some(amount), "fixed", Some(target), None)
        };
        for (row, conditions) in [
            (manual(Decimal::new(10_005, 3), None, &["211"]), Vec::new()),
            (
                manual(Decimal::from(10), Some(Decimal::new(15, 1)), &["221", "01"]),
                Vec::new(),
            ),
            (
                row("fixed", Some(Decimal::new(1, 3)), "fixed", Some(&["211"]), None),
                vec![under(&["311"])],
            ),
        ] {
            let error = parse_line(row, conditions, "EUR", &kept_in).unwrap_err();
            assert_eq!(error.code(), tonic::Code::InvalidArgument);
        }
        assert!(
            parse_line(manual(Decimal::from(10), None, &["211"]), Vec::new(), "EUR", &kept_in)
                .is_ok()
        );
    }

    fn parse(row: LineRow, conditions: Vec<Condition>) -> Result<Line, Status> {
        parse_line(row, conditions, "EUR", &eur(&[&["411"]]))
    }

    fn row(
        take: &str,
        amount: Option<Decimal>,
        target_mode: &str,
        target: Option<&[&str]>,
        rewrite: Option<&str>,
    ) -> LineRow {
        LineRow {
            id: 1,
            label: None,
            kind: "query".into(),
            group_by: "account".into(),
            take: take.into(),
            take_amount: amount,
            take_quantity: None,
            when: "any".into(),
            target_mode: target_mode.into(),
            target_account: target.map(path),
            counter_account: None,
            rewrite_from: rewrite.map(str::to_string),
        }
    }

    #[test]
    fn line_choices_are_offered_and_listed_when_refused() {
        for (field, names) in [
            (AccountingField::CarryForwardLineKind, &["query", "manual"][..]),
            (AccountingField::CarryForwardGroupBy, &["total", "account"][..]),
            (AccountingField::CarryForwardWhen, &["any", "positive", "negative"][..]),
            (AccountingField::CarryForwardOperator, &["is", "under", "not"][..]),
        ] {
            assert_eq!(enum_values(field).unwrap(), names);
        }
        let refused = LineRow {
            when: "Positive".into(),
            ..row("all", None, "fixed", Some(&["411"]), None)
        };
        let error = parse(refused, vec![under(&["311"])]).unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert!(error.message().contains("any, positive, negative"), "{error}");

        let error = parse_condition(1, "account", "below", "311").unwrap_err();
        assert!(error.message().contains("unknown operator 'below'"), "{error}");
        for (name, side) in [("debit", Side::Debit), ("credit", Side::Credit)] {
            assert_eq!(parse_condition(1, "side", "is", name).unwrap().test, Test::Side(side));
            assert_eq!(<&str>::from(side), name);
        }
        assert!(parse_condition(1, "side", "is", "Debit").is_err());
    }

    #[test]
    fn deleting_fixed_query_conditions_does_not_create_a_manual_amount() {
        let query_row = || LineRow {
            group_by: "total".into(),
            ..row("fixed", Some(Decimal::from(600)), "fixed", Some(&["411"]), None)
        };
        let selected = parse(query_row(), vec![under(&["311"])]).unwrap();
        let cleared = parse(query_row(), Vec::new()).unwrap();
        let targets = eur(&[&["411"]]);

        let selected =
            evaluate(&[selected], vec![record(&["311"], -1000)], "EUR", &targets).unwrap();
        assert_eq!(landed(&selected), vec![(1, path(&["411"]), d(-600))]);

        assert_eq!(cleared.body, Body::Incomplete);
        let cleared = evaluate(&[cleared], vec![record(&["311"], -1000)], "EUR", &targets).unwrap();
        assert!(cleared.allocations.is_empty());
        assert_eq!(cleared.taken_share, vec![Decimal::ZERO]);
        assert!(
            cleared
                .problems
                .contains(&Problem::MatchesNothing { line_id: 1 })
        );
        assert!(cleared.problems.contains(&Problem::LeftBehind {
            account: path(&["311"]),
            amount: d(-1000),
            quantity: None,
        }));
    }

    #[test]
    fn lines_and_conditions_are_parsed_strictly() {
        let conditions = || vec![under(&["311"])];
        assert!(parse(row("all", None, "same", None, None), conditions()).is_ok());
        assert!(
            parse(
                row("rewrite", None, "rewrite", Some(&["315"]), Some("311")),
                conditions()
            )
            .is_err()
        );
        assert!(
            parse(
                row("all", None, "rewrite", Some(&["315"]), Some("311")),
                conditions()
            )
            .is_ok()
        );
        assert!(
            parse(
                row("all", None, "rewrite", Some(&["315"]), None),
                conditions()
            )
            .is_err()
        );
        assert!(parse(row("all", None, "same", Some(&["311"]), None), conditions()).is_err());
        assert!(
            parse(row("all", Some(Decimal::from(1)), "same", None, None), conditions()).is_err()
        );
        assert!(
            parse(
                row("percent", Some(Decimal::from(101)), "same", None, None),
                conditions()
            )
            .is_err()
        );
        assert!(
            parse(row("fixed", Some(Decimal::from(-5)), "same", None, None), conditions()).is_err()
        );
        assert!(
            parse(
                LineRow {
                    group_by: "total".into(),
                    ..row("all", None, "same", None, None)
                },
                conditions()
            )
            .is_err()
        );
        assert!(
            parse(
                LineRow {
                    kind: "steel".into(),
                    ..row("all", None, "same", None, None)
                },
                conditions()
            )
            .is_err()
        );

        let typed_row = || LineRow {
            kind: "manual".into(),
            group_by: "total".into(),
            ..row("fixed", Some(Decimal::from(-1500)), "fixed", Some(&["411"]), None)
        };
        assert_eq!(
            parse(typed_row(), Vec::new()).unwrap().body,
            Body::Typed {
                amount: d(-1500),
                quantity: None,
                target: path(&["411"])
            }
        );
        assert!(
            parse(
                LineRow {
                    take: "all".into(),
                    ..typed_row()
                },
                Vec::new()
            )
            .is_err()
        );
        assert!(parse(typed_row(), conditions()).is_err());
        assert!(
            parse(
                LineRow {
                    take_amount: None,
                    ..typed_row()
                },
                Vec::new()
            )
            .is_err()
        );
        assert!(
            parse(
                LineRow {
                    group_by: "account".into(),
                    ..typed_row()
                },
                Vec::new()
            )
            .is_err()
        );
        assert!(
            parse(
                LineRow {
                    when: "negative".into(),
                    ..typed_row()
                },
                Vec::new()
            )
            .is_err()
        );
        assert!(
            parse(
                LineRow {
                    target_mode: "same".into(),
                    target_account: None,
                    ..typed_row()
                },
                Vec::new()
            )
            .is_err()
        );
        assert!(
            parse(
                LineRow {
                    take_quantity: Some(Decimal::from(1)),
                    ..typed_row()
                },
                conditions()
            )
            .is_err()
        );

        assert_eq!(
            parse_condition(1, "class", "is", " N ").unwrap(),
            class(StatementClass::Expenses)
        );
        assert_eq!(
            parse_condition(1, "currency", "not", "czk").unwrap(),
            Condition {
                operator: Operator::Not,
                test: Test::Currency("CZK".into())
            }
        );
        assert!(parse_condition(1, "class", "under", "N").is_err());
        assert!(parse_condition(1, "side", "is", "left").is_err());
        assert!(parse_condition(1, "partner", "is", "x").is_err());
        assert!(parse_condition(1, "account", "contains", "311").is_err());
    }
}
