//! Opens a new financial year from the carry-forward tables.
//!
//! A transfer reads one predecessor year (none for a first year). Each of its
//! values says what is taken from that year, and each value's destinations say
//! which account of the new year receives it and how much of it. The tables are
//! edited as ordinary records: every write is validated here, what each
//! destination carries is stored when the predecessor year closes, and the new
//! year opens from those stored values. An account without a destination opens
//! at zero. Checks never stop a year from opening; they are reported.

use std::collections::{BTreeMap, BTreeSet};

use common::proto::komp_ac::accounting::{
    CarryForwardInput, CarryForwardLine, CarryForwardShare, CarryForwardSource,
    CarryForwardSplitIssue, CarryForwardValueKind, LeftBehindBalance, LeftBehindQuantity,
    ListCarryForwardRequest, ListCarryForwardResponse, OpeningBalanceStatus, ReportStatementClass,
};
use rust_decimal::{Decimal, RoundingStrategy};
use sqlx::{PgPool, Postgres, Row, Transaction};
use tonic::Status;

use super::{
    DenominationBalanceKey, PeriodContext, PeriodStatus, account_aggregate_balances,
    account_denomination_balances, account_denomination_currency, direct_account_balances,
    ensure_target_is_mutable, external_account, internal_commit, internal_start,
    load_account_denomination_currencies, load_period_context, lock_carry_forward_rules,
    money_text, parsed_segments, row_error, validate_period_id, zero_money,
};
use crate::capabilities::contracts::{RowContext, RowMutation, RowPhase};
use crate::catalog::shared::row_data::PhysicalRow;
use crate::column_types::money::{IsoMoney, money_from_decimal};
use crate::modules::accounting::account_values::StatementClass;
use crate::modules::accounting::relations::resolve_accounting_relations_for_schema_id;

pub(crate) const TRANSFERS: &str = "accounting_carry_forward_transfers";
pub(crate) const VALUES: &str = "accounting_carry_forward_values";
pub(crate) const DESTINATIONS: &str = "accounting_carry_forward_destinations";
pub(crate) const TABLES: [&str; 3] = [TRANSFERS, VALUES, DESTINATIONS];
pub(crate) const VALUE_KIND_TYPE: &str = "carry_forward_value_kind";
pub(crate) const SHARE_TYPE: &str = "carry_forward_share";
pub(crate) const VALUE_KINDS: [&str; 3] = ["balance", "result", "manual"];
pub(crate) const SHARES: [&str; 4] = ["whole", "fixed", "percent", "rest"];
/// Destination columns only the server writes.
pub(crate) const STORED_COLUMNS: [&str; 4] =
    ["stored_amount", "stored_quantity", "stored_from", "stored_at"];

/// What a value takes from the predecessor year.
#[derive(Clone, Debug, PartialEq)]
enum Value {
    /// Closing balance of a predecessor account, including its subaccounts.
    Balance { source: Vec<String> },
    /// Sum of the predecessor accounts in the chosen statement classes.
    Result { classes: Vec<StatementClass> },
    /// Amount entered by the user, already in this profile's currency. The
    /// quantity belongs to a target account kept in a foreign currency.
    Manual { amount: Decimal, quantity: Option<Decimal> },
}

/// How much of a value one destination takes.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Share {
    Whole,
    /// A part in this profile's currency, taken with the value's sign.
    Fixed(Decimal),
    Percent(Decimal),
    /// What the value's other destinations leave, including rounding.
    Rest,
}

#[derive(Clone, Debug)]
struct Stored {
    amount: Decimal,
    quantity: Option<Decimal>,
    at: jiff::Timestamp,
}

#[derive(Clone, Debug)]
struct Destination {
    id: i64,
    target: Vec<String>,
    share: Share,
    stored: Option<Stored>,
}

#[derive(Clone, Debug)]
struct ValueRule {
    id: i64,
    value: Value,
    destinations: Vec<Destination>,
}

#[derive(Clone, Debug)]
struct Transfer {
    id: i64,
    source_period_id: Option<i64>,
    rate: Option<Decimal>,
    rate_reason: Option<String>,
    values: Vec<ValueRule>,
}

impl Transfer {
    /// Whether every destination carries a value stored at the predecessor's close.
    fn stored(&self) -> bool {
        self.source_period_id.is_some()
            && self.values.iter().any(|value| !value.destinations.is_empty())
            && self
                .values
                .iter()
                .flat_map(|value| &value.destinations)
                .all(|destination| destination.stored.is_some())
    }
}

/// Statement class of each predecessor account. An account without its own
/// class takes the class of its nearest classified ancestor.
#[derive(Default)]
struct Classes(BTreeMap<Vec<String>, StatementClass>);

impl Classes {
    fn of(&self, path: &[String]) -> Option<StatementClass> {
        (1..=path.len()).rev().find_map(|depth| self.0.get(&path[..depth]).copied())
    }
}

impl ValueRule {
    /// Whether the value includes what is posted directly to predecessor `path`.
    fn covers(&self, path: &[String], classes: &Classes) -> bool {
        match &self.value {
            Value::Balance { source } => path.starts_with(source),
            Value::Result { classes: wanted } => {
                classes.of(path).is_some_and(|class| wanted.contains(&class))
            }
            Value::Manual { .. } => false,
        }
    }
}

/// What the predecessor year holds, as the values read it.
struct SourceData {
    currency: String,
    aggregates: BTreeMap<Vec<String>, IsoMoney>,
    direct: BTreeMap<Vec<String>, IsoMoney>,
    quantities: BTreeMap<DenominationBalanceKey, IsoMoney>,
    classes: Classes,
}

impl SourceData {
    fn empty(currency: &str) -> Self {
        Self {
            currency: currency.to_string(),
            aggregates: BTreeMap::new(),
            direct: BTreeMap::new(),
            quantities: BTreeMap::new(),
            classes: Classes::default(),
        }
    }
}

/// What one destination carries into the new year.
#[derive(Clone, Debug)]
struct Line {
    destination_id: i64,
    target: Vec<String>,
    amount: IsoMoney,
    quantity: Option<IsoMoney>,
    inputs: Vec<CarryForwardInput>,
}

#[derive(Default)]
struct Resolved {
    lines: Vec<Line>,
    left_behind: Vec<(Vec<String>, IsoMoney)>,
    left_quantities: BTreeMap<DenominationBalanceKey, Decimal>,
    used_twice: BTreeSet<Vec<String>>,
    split_issues: Vec<(i64, IsoMoney, IsoMoney)>,
}

/// Openings a new year receives from all its transfers: book value posted
/// directly to each target account, and foreign quantities by exact account.
#[derive(Default)]
pub(super) struct YearOpenings {
    pub(super) book: BTreeMap<Vec<String>, IsoMoney>,
    pub(super) quantities: BTreeMap<DenominationBalanceKey, IsoMoney>,
}

fn invalid(detail: impl Into<String>) -> Status {
    Status::invalid_argument(detail.into())
}

fn read_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!("Failed to read carry-forward tables: {error}"))
}

fn write_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!("Failed to store carry-forward values: {error}"))
}

fn add(total: &mut IsoMoney, amount: IsoMoney) -> Result<(), Status> {
    *total = crate::column_types::money::add_money(*total, amount).map_err(crate::error::internal)?;
    Ok(())
}

fn round(amount: Decimal, currency: &str) -> Result<Decimal, Status> {
    let exponent = zero_money(currency)?.currency().exponent;
    Ok(amount.round_dp_with_strategy(exponent, RoundingStrategy::MidpointAwayFromZero))
}

fn present(text: Option<String>) -> Option<String> {
    text.filter(|value| !value.trim().is_empty())
}

fn parse_value(
    id: i64,
    kind: &str,
    source: Option<String>,
    includes: [bool; 4],
    amount: Option<Decimal>,
    quantity: Option<Decimal>,
) -> Result<Value, Status> {
    let refuse = |what: &str| invalid(format!("Carry-forward value {id}: {what}"));
    let any_class = includes.iter().any(|include| *include);
    match kind {
        "balance" => {
            if any_class || amount.is_some() || quantity.is_some() {
                return Err(refuse("a balance takes only a source account"));
            }
            let source = present(source).ok_or_else(|| refuse("a balance needs a source account"))?;
            Ok(Value::Balance { source: parsed_segments(&source, "source account")? })
        }
        "result" => {
            if present(source).is_some() || amount.is_some() || quantity.is_some() {
                return Err(refuse("a result takes only statement classes"));
            }
            let classes = [
                StatementClass::Assets,
                StatementClass::EquityAndLiabilities,
                StatementClass::Expenses,
                StatementClass::Revenue,
            ]
            .into_iter()
            .zip(includes)
            .filter_map(|(class, include)| include.then_some(class))
            .collect::<Vec<_>>();
            if classes.is_empty() {
                return Err(refuse("a result needs at least one statement class"));
            }
            Ok(Value::Result { classes })
        }
        "manual" => {
            if present(source).is_some() || any_class {
                return Err(refuse("a manual value takes only an amount and a quantity"));
            }
            let amount = amount.ok_or_else(|| refuse("a manual value needs an amount"))?;
            Ok(Value::Manual { amount, quantity })
        }
        other => Err(refuse(&format!("unknown kind '{other}'; use balance, result or manual"))),
    }
}

fn parse_share(id: i64, share: &str, amount: Option<Decimal>) -> Result<Share, Status> {
    let refuse = |what: &str| invalid(format!("Carry-forward destination {id}: {what}"));
    match (share, amount) {
        ("whole", None) => Ok(Share::Whole),
        ("rest", None) => Ok(Share::Rest),
        ("whole" | "rest", Some(_)) => Err(refuse("this share takes no amount")),
        ("fixed", Some(amount)) if amount > Decimal::ZERO => Ok(Share::Fixed(amount)),
        ("percent", Some(percent)) if percent > Decimal::ZERO && percent <= Decimal::ONE_HUNDRED => {
            Ok(Share::Percent(percent))
        }
        ("fixed", _) => Err(refuse("a fixed share needs a positive amount")),
        ("percent", _) => Err(refuse("a percent share needs a value above 0 and at most 100")),
        (other, _) => Err(refuse(&format!("unknown share '{other}'; use whole, fixed, percent or rest"))),
    }
}

/// Checks the destinations of one value against each other.
fn validate_destinations(value: &ValueRule) -> Result<(), Status> {
    let count = |wanted: fn(&Share) -> bool| {
        value.destinations.iter().filter(|destination| wanted(&destination.share)).count()
    };
    let wholes = count(|share| matches!(share, Share::Whole));
    let rests = count(|share| matches!(share, Share::Rest));
    let percents = value
        .destinations
        .iter()
        .filter_map(|destination| match destination.share {
            Share::Percent(percent) => Some(percent),
            _ => None,
        })
        .collect::<Vec<_>>();
    let refuse = |what: &str| invalid(format!("Carry-forward value {}: {what}", value.id));
    if wholes > 0 && value.destinations.len() > 1 {
        return Err(refuse("a destination taking the whole value must be its only destination"));
    }
    if rests > 1 {
        return Err(refuse("only one destination may take the rest"));
    }
    if !percents.is_empty() && rests == 0 {
        return Err(refuse("a split by percent needs one destination taking the rest"));
    }
    if percents.iter().sum::<Decimal>() > Decimal::ONE_HUNDRED {
        return Err(refuse("its percent shares add up to more than 100"));
    }
    Ok(())
}

/// Reads and shapes the carry-forward tables of one profile.
async fn load_transfers(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    profile_name: &str,
) -> Result<Vec<Transfer>, Status> {
    let transfer_rows = sqlx::query(
        "SELECT id, source_period_id, conversion_rate, conversion_reason
         FROM accounting_carry_forward_transfers WHERE schema_id = $1 AND deleted = FALSE ORDER BY id",
    )
    .bind(schema_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(read_error)?;
    let value_rows = sqlx::query(
        r#"SELECT id, transfer_id, kind, source_account,
                  include_assets, include_liabilities, include_expenses, include_revenue,
                  manual_amount, manual_quantity
           FROM accounting_carry_forward_values WHERE schema_id = $1 AND deleted = FALSE ORDER BY id"#,
    )
    .bind(schema_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(read_error)?;
    let destination_rows = sqlx::query(
        r#"SELECT id, value_id, target_account, share, share_amount,
                  stored_amount, stored_quantity, stored_at
           FROM accounting_carry_forward_destinations WHERE schema_id = $1 AND deleted = FALSE ORDER BY id"#,
    )
    .bind(schema_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(read_error)?;
    if transfer_rows.is_empty() && value_rows.is_empty() && destination_rows.is_empty() {
        return Ok(Vec::new());
    }

    let tracking = crate::modules::accounting::accounts::tracking::resolve_account_tracking_relation(
        &mut **tx,
        profile_name,
    )
    .await?;
    let paths = crate::modules::accounting::accounts::tracking::load_account_paths(&mut **tx, &tracking).await?;
    let mut destinations = BTreeMap::<i64, Vec<Destination>>::new();
    for row in &destination_rows {
        let id: i64 = row.try_get("id").map_err(row_error)?;
        let target: Option<i64> = row.try_get("target_account").map_err(row_error)?;
        let target = target.ok_or_else(|| invalid(format!("Carry-forward destination {id} needs a target account")))?;
        let target = paths.get(&target).cloned().ok_or_else(|| {
            invalid(format!("The target account of carry-forward destination {id} no longer exists"))
        })?;
        let share: String = row.try_get("share").map_err(row_error)?;
        let stored_at: Option<jiff_sqlx::Timestamp> = row.try_get("stored_at").map_err(row_error)?;
        let stored = match stored_at {
            Some(at) => Some(Stored {
                amount: row
                    .try_get::<Option<Decimal>, _>("stored_amount")
                    .map_err(row_error)?
                    .ok_or_else(|| {
                        crate::error::data_loss(format!("Carry-forward destination {id} has no stored amount"))
                    })?,
                quantity: row.try_get("stored_quantity").map_err(row_error)?,
                at: at.to_jiff(),
            }),
            None => None,
        };
        let value_id: i64 = row.try_get("value_id").map_err(row_error)?;
        destinations.entry(value_id).or_default().push(Destination {
            id,
            target,
            share: parse_share(id, share.trim(), row.try_get("share_amount").map_err(row_error)?)?,
            stored,
        });
    }

    let mut values = BTreeMap::<i64, Vec<ValueRule>>::new();
    for row in &value_rows {
        let id: i64 = row.try_get("id").map_err(row_error)?;
        let kind: String = row.try_get("kind").map_err(row_error)?;
        let includes = [
            row.try_get("include_assets").map_err(row_error)?,
            row.try_get("include_liabilities").map_err(row_error)?,
            row.try_get("include_expenses").map_err(row_error)?,
            row.try_get("include_revenue").map_err(row_error)?,
        ];
        let value = parse_value(
            id,
            kind.trim(),
            row.try_get("source_account").map_err(row_error)?,
            includes,
            row.try_get("manual_amount").map_err(row_error)?,
            row.try_get("manual_quantity").map_err(row_error)?,
        )?;
        let transfer_id: i64 = row.try_get("transfer_id").map_err(row_error)?;
        values.entry(transfer_id).or_default().push(ValueRule {
            id,
            value,
            destinations: destinations.remove(&id).unwrap_or_default(),
        });
    }
    if let Some(orphan) = destinations.values().flatten().next() {
        return Err(invalid(format!(
            "Carry-forward destination {} belongs to a deleted value; delete the destination too",
            orphan.id
        )));
    }

    let mut transfers = Vec::with_capacity(transfer_rows.len());
    for row in &transfer_rows {
        let id: i64 = row.try_get("id").map_err(row_error)?;
        transfers.push(Transfer {
            id,
            source_period_id: row.try_get("source_period_id").map_err(row_error)?,
            rate: row.try_get("conversion_rate").map_err(row_error)?,
            rate_reason: present(row.try_get("conversion_reason").map_err(row_error)?),
            values: values.remove(&id).unwrap_or_default(),
        });
    }
    if let Some(orphan) = values.values().flatten().next() {
        return Err(invalid(format!(
            "Carry-forward value {} belongs to a deleted transfer; delete its values first",
            orphan.id
        )));
    }
    Ok(transfers)
}

/// The financial year of a profile: its one annual period.
async fn profile_year(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
) -> Result<Option<PeriodContext>, Status> {
    let ids: Vec<i64> = sqlx::query_scalar(
        "SELECT id FROM accounting_periods WHERE schema_id = $1 AND financial_year_id IS NULL",
    )
    .bind(schema_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(read_error)?;
    match ids.as_slice() {
        [] => Ok(None),
        [id] => load_period_context(tx, *id).await.map(Some),
        _ => Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-973e39821f8f")),
    }
}

/// Checks what only the database can tell: predecessor years, currencies,
/// source accounts and the currencies target accounts are kept in.
async fn validate(
    tx: &mut Transaction<'_, Postgres>,
    year: &PeriodContext,
    transfers: &[Transfer],
) -> Result<(), Status> {
    let denominations = load_account_denomination_currencies(tx, year).await?;
    let mut sources = BTreeSet::new();
    for transfer in transfers {
        let refuse = |what: &str| invalid(format!("Carry-forward transfer {}: {what}", transfer.id));
        for value in &transfer.values {
            validate_destinations(value)?;
            if let Value::Manual { quantity, .. } = &value.value
                && !value.destinations.is_empty()
            {
                manual_quantity(value, *quantity, &year.currency, &denominations)?;
            }
        }
        let Some(source_id) = transfer.source_period_id else {
            if transfer.values.iter().any(|value| !matches!(value.value, Value::Manual { .. })) {
                return Err(refuse("without a predecessor year it takes manual values only"));
            }
            if transfer.rate.is_some() {
                return Err(refuse("without a predecessor year it has nothing to convert"));
            }
            continue;
        };
        if !sources.insert(source_id) {
            return Err(refuse("another transfer already reads this predecessor year"));
        }
        let annual: Option<bool> =
            sqlx::query_scalar("SELECT financial_year_id IS NULL FROM accounting_periods WHERE id = $1")
                .bind(source_id)
                .fetch_optional(&mut **tx)
                .await
                .map_err(read_error)?;
        match annual {
            None => return Err(refuse("its predecessor year does not exist")),
            Some(false) => return Err(refuse("it must read a whole year, not a period inside one")),
            Some(true) => {}
        }
        let source = load_period_context(tx, source_id).await?;
        if source.schema_id == year.schema_id {
            return Err(refuse("it must read another profile's year"));
        }
        if source.end >= year.start {
            return Err(refuse("it must read a year that ends before this one starts"));
        }
        match (source.currency == year.currency, transfer.rate) {
            (true, Some(_)) => {
                return Err(refuse("both years use the same currency, so it takes no conversion rate"));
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
        for value in &transfer.values {
            if let Value::Balance { source: account } = &value.value {
                account_denomination_currency(tx, &source, account).await?;
            }
        }
    }
    Ok(())
}

/// Classes of the predecessor's accounts, loaded only when a value reads them.
async fn load_classes(
    tx: &mut Transaction<'_, Postgres>,
    source: &PeriodContext,
) -> Result<Classes, Status> {
    let catalogue = super::super::profit_loss::catalogue_accounts(tx, &source.profile_name).await?;
    let tracking = crate::modules::accounting::accounts::tracking::resolve_account_tracking_relation(
        &mut **tx,
        &source.profile_name,
    )
    .await?;
    let paths = crate::modules::accounting::accounts::tracking::load_account_paths(&mut **tx, &tracking).await?;
    let mut classes = BTreeMap::new();
    for (account, class) in catalogue {
        let Some(class) = class.filter(|class| !class.is_empty()) else {
            continue;
        };
        let class = StatementClass::parse(&class)
            .ok_or_else(|| Status::failed_precondition("An account has an invalid statement classification"))?;
        if let Some(path) = paths.get(&account) {
            classes.insert(path.clone(), class);
        }
    }
    Ok(Classes(classes))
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
    let mut aggregates = Box::pin(account_aggregate_balances(tx, source.clone())).await?;
    undo_income_transfer(tx, &source, &mut aggregates).await?;
    let quantities = Box::pin(account_denomination_balances(tx, source.clone())).await?;
    let classes = if transfer.values.iter().any(|value| matches!(value.value, Value::Result { .. })) {
        load_classes(tx, &source).await?
    } else {
        Classes::default()
    };
    Ok(SourceData {
        currency: source.currency.clone(),
        direct: direct_account_balances(&aggregates)?,
        aggregates,
        quantities,
        classes,
    })
}

/// Reads the predecessor as it stood before its closing moved expenses and
/// revenue into the result account, the way its financial statements read it.
/// Otherwise closing would empty those accounts and change every value that
/// reads them between the open and the closed year.
async fn undo_income_transfer(
    tx: &mut Transaction<'_, Postgres>,
    source: &PeriodContext,
    aggregates: &mut BTreeMap<Vec<String>, IsoMoney>,
) -> Result<(), Status> {
    let relations = resolve_accounting_relations_for_schema_id(tx, source.schema_id).await?;
    let accounts = crate::modules::accounting::accounts::tracking::resolve_account_tracking_relation(
        &mut **tx,
        &source.profile_name,
    )
    .await?;
    let account_paths = crate::modules::accounting::accounts::tracking::load_account_paths(&mut **tx, &accounts).await?;
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT line.account_ref AS account_id,
                  COALESCE(SUM(line.amount) FILTER (WHERE line.side = 'debit'), 0)
                  - COALESCE(SUM(line.amount) FILTER (WHERE line.side = 'credit'), 0) AS balance
           FROM accounting_profit_loss_transfer_runs run
           JOIN {} line ON line.journal_entry_id = run.journal_id AND line.deleted = FALSE
           WHERE run.period_id = $1 AND run.reversed_at IS NULL
           GROUP BY line.account_ref"#,
        relations.journal_lines(),
    )))
    .bind(source.id)
    .fetch_all(&mut **tx)
    .await
    .map_err(read_error)?;
    for row in rows {
        let account_id: i64 = row.try_get("account_id").map_err(row_error)?;
        let moved: Decimal = row.try_get("balance").map_err(row_error)?;
        let segments = account_paths.get(&account_id).ok_or_else(|| {
            crate::error::internal(format!("Account {account_id} of the income transfer is missing from the account hierarchy"))
        })?;
        // Aggregates are rolled up, so the account and each parent change.
        for depth in 1..=segments.len() {
            let balance = aggregates
                .entry(segments[..depth].to_vec())
                .or_insert(zero_money(&source.currency)?);
            *balance = money_from_decimal(*balance.amount() - moved, &source.currency)
                .map_err(crate::error::internal)?;
        }
    }
    Ok(())
}

/// Predecessor accounts that make up a value, with what each holds.
fn value_inputs(value: &ValueRule, source: &SourceData) -> Result<Vec<CarryForwardInput>, Status> {
    let mut inputs = BTreeMap::<Vec<String>, CarryForwardInput>::new();
    for (path, balance) in &source.direct {
        if value.covers(path, &source.classes) && !balance.is_zero() {
            inputs.insert(path.clone(), CarryForwardInput {
                account: external_account(path.clone())?,
                balance: money_text(*balance),
                ..Default::default()
            });
        }
    }
    let Value::Balance { source: prefix } = &value.value else {
        return Ok(inputs.into_values().collect());
    };
    for ((path, denomination), quantity) in &source.quantities {
        if !path.starts_with(prefix) || quantity.is_zero() {
            continue;
        }
        if !inputs.contains_key(path) {
            inputs.insert(path.clone(), CarryForwardInput {
                account: external_account(path.clone())?,
                balance: money_text(zero_money(&source.currency)?),
                ..Default::default()
            });
        }
        if let Some(input) = inputs.get_mut(path) {
            input.denomination_currency = denomination.clone();
            input.quantity = money_text(*quantity);
        }
    }
    Ok(inputs.into_values().collect())
}

/// Book value (in this profile's currency) and foreign quantities a value
/// takes, before it is split.
fn value_amounts(
    value: &ValueRule,
    source: &SourceData,
    rate: Option<Decimal>,
    currency: &str,
) -> Result<(Decimal, BTreeMap<String, Decimal>), Status> {
    let (book, converted) = match &value.value {
        Value::Balance { source: account } => (
            source.aggregates.get(account).map(|balance| *balance.amount()).unwrap_or_default(),
            true,
        ),
        Value::Result { .. } => (
            source
                .direct
                .iter()
                .filter(|(path, _)| value.covers(path, &source.classes))
                .map(|(_, balance)| *balance.amount())
                .sum(),
            true,
        ),
        Value::Manual { amount, .. } => (*amount, false),
    };
    let book = match (converted, rate) {
        (true, Some(rate)) => book
            .checked_div(rate)
            .ok_or_else(|| crate::i18n::status(tonic::Code::OutOfRange, "server-5aa1756abe7e"))?,
        _ => book,
    };
    let mut quantities = BTreeMap::new();
    if let Value::Balance { source: account } = &value.value {
        for ((path, denomination), quantity) in &source.quantities {
            if path.starts_with(account) {
                *quantities.entry(denomination.clone()).or_insert(Decimal::ZERO) += *quantity.amount();
            }
        }
    }
    Ok((round(book, currency)?, quantities))
}

/// Splits `total` over the destinations' shares in proportion to how they
/// split `value`; "whole" and "rest" take what the others leave.
fn split(total: Decimal, value: Decimal, shares: &[Share], currency: &str) -> Result<Vec<Decimal>, Status> {
    let sign = if value.is_sign_negative() { -Decimal::ONE } else { Decimal::ONE };
    let mut parts = Vec::with_capacity(shares.len());
    for share in shares {
        let part = match share {
            Share::Whole | Share::Rest => Decimal::ZERO,
            Share::Fixed(_) if value.is_zero() => Decimal::ZERO,
            Share::Fixed(amount) => total * (*amount * sign) / value,
            Share::Percent(percent) => total * *percent / Decimal::ONE_HUNDRED,
        };
        parts.push(round(part, currency)?);
    }
    let taken: Decimal = parts.iter().sum();
    for (part, share) in parts.iter_mut().zip(shares) {
        if matches!(share, Share::Whole | Share::Rest) {
            *part = total - taken;
        }
    }
    Ok(parts)
}

/// Foreign quantity of a manual value with destinations. One quantity belongs
/// to destinations kept in one foreign currency; destinations kept in this
/// profile's currency take none.
fn manual_quantity<'a>(
    value: &ValueRule,
    quantity: Option<Decimal>,
    currency: &str,
    denominations: &'a BTreeMap<Vec<String>, String>,
) -> Result<Option<(&'a String, Decimal)>, Status> {
    let refuse = |what: String| invalid(format!("Carry-forward value {}: {what}", value.id));
    let mut kept = BTreeSet::new();
    for destination in &value.destinations {
        kept.insert(denominations.get(&destination.target).ok_or_else(|| missing_target(&destination.target))?);
    }
    let foreign = kept.iter().copied().filter(|denomination| *denomination != currency).collect::<Vec<_>>();
    match (quantity, foreign.as_slice()) {
        (None, []) => Ok(None),
        (None, [denomination, ..]) => {
            Err(refuse(format!("a destination is kept in {denomination}; enter the value's quantity")))
        }
        (Some(_), []) => Err(refuse(format!("its destinations are kept in {currency}; a quantity does not apply"))),
        (Some(quantity), [denomination]) if kept.len() == 1 => Ok(Some((*denomination, quantity))),
        (Some(_), _) => Err(refuse(format!(
            "its destinations are kept in {}; one quantity needs destinations kept in one foreign currency",
            kept.iter().map(|denomination| denomination.as_str()).collect::<Vec<_>>().join(", ")
        ))),
    }
}

/// What every destination of a transfer carries, with the checks of its year.
fn resolve(
    transfer: &Transfer,
    source: &SourceData,
    currency: &str,
    denominations: &BTreeMap<Vec<String>, String>,
) -> Result<Resolved, Status> {
    let mut resolved = Resolved::default();
    for value in &transfer.values {
        if value.destinations.is_empty() {
            continue;
        }
        let (book, mut quantities) = value_amounts(value, source, transfer.rate, currency)?;
        let shares = value.destinations.iter().map(|destination| destination.share).collect::<Vec<_>>();
        let book_parts = split(book, book, &shares, currency)?;
        let takes_rest = shares.iter().any(|share| matches!(share, Share::Whole | Share::Rest));
        let assigned: Decimal = book_parts
            .iter()
            .zip(&shares)
            .filter(|(_, share)| !matches!(share, Share::Whole | Share::Rest))
            .map(|(part, _)| *part)
            .sum();
        let unassigned = book - assigned;
        let overdrawn = !unassigned.is_zero()
            && !book.is_zero()
            && unassigned.is_sign_negative() != book.is_sign_negative();
        if (!takes_rest && !unassigned.is_zero()) || (takes_rest && overdrawn) {
            resolved.split_issues.push((
                value.id,
                money_from_decimal(book, currency).map_err(crate::error::internal)?,
                money_from_decimal(unassigned, currency).map_err(crate::error::internal)?,
            ));
        }
        if let Value::Manual { quantity, .. } = &value.value
            && let Some((denomination, quantity)) = manual_quantity(value, *quantity, currency, denominations)?
        {
            quantities.insert(denomination.clone(), quantity);
        }
        let inputs = value_inputs(value, source)?;
        let mut quantity_parts = BTreeMap::<String, Vec<Decimal>>::new();
        for (denomination, total) in &quantities {
            quantity_parts.insert(denomination.clone(), split(*total, book, &shares, denomination)?);
        }
        for (index, destination) in value.destinations.iter().enumerate() {
            let target_denomination = denominations
                .get(&destination.target)
                .ok_or_else(|| missing_target(&destination.target))?;
            let mut quantity = None;
            for (denomination, parts) in &quantity_parts {
                let part = parts[index];
                if denomination == target_denomination && denomination != currency {
                    quantity = Some(money_from_decimal(part, denomination).map_err(crate::error::internal)?);
                } else if !part.is_zero() {
                    let account = match &value.value {
                        Value::Balance { source } => source.clone(),
                        _ => destination.target.clone(),
                    };
                    *resolved.left_quantities.entry((account, denomination.clone())).or_default() += part;
                }
            }
            if quantity.is_none() && target_denomination != currency {
                quantity = Some(zero_money(target_denomination)?);
            }
            resolved.lines.push(Line {
                destination_id: destination.id,
                target: destination.target.clone(),
                amount: money_from_decimal(book_parts[index], currency).map_err(crate::error::internal)?,
                quantity,
                inputs: inputs.clone(),
            });
        }
    }

    let carrying = transfer.values.iter().filter(|value| !value.destinations.is_empty()).collect::<Vec<_>>();
    for (path, balance) in &source.direct {
        let readers = carrying.iter().filter(|value| value.covers(path, &source.classes)).count();
        if readers == 0 && !balance.is_zero() {
            resolved.left_behind.push((path.clone(), *balance));
        }
        if readers > 1 {
            resolved.used_twice.insert(path.clone());
        }
    }
    for ((path, denomination), quantity) in &source.quantities {
        let read = carrying
            .iter()
            .any(|value| matches!(&value.value, Value::Balance { source } if path.starts_with(source)));
        if !read && !quantity.is_zero() {
            *resolved.left_quantities.entry((path.clone(), denomination.clone())).or_default() += *quantity.amount();
        }
    }
    resolved.left_quantities.retain(|_, quantity| !quantity.is_zero());
    Ok(resolved)
}

/// What a transfer's destinations carry from the values stored at the
/// predecessor's close.
fn stored_lines(
    transfer: &Transfer,
    currency: &str,
    denominations: &BTreeMap<Vec<String>, String>,
) -> Result<Vec<Line>, Status> {
    let mut lines = Vec::new();
    for destination in transfer.values.iter().flat_map(|value| &value.destinations) {
        let stored = destination
            .stored
            .as_ref()
            .ok_or_else(|| crate::error::internal("Carry-forward destination has no stored value"))?;
        let denomination = denominations
            .get(&destination.target)
            .ok_or_else(|| missing_target(&destination.target))?;
        let quantity = if denomination != currency {
            Some(money_from_decimal(stored.quantity.unwrap_or_default(), denomination).map_err(crate::error::internal)?)
        } else {
            None
        };
        lines.push(Line {
            destination_id: destination.id,
            target: destination.target.clone(),
            amount: money_from_decimal(stored.amount, currency).map_err(crate::error::internal)?,
            quantity,
            inputs: Vec::new(),
        });
    }
    Ok(lines)
}

pub(super) fn missing_target(target: &[String]) -> Status {
    Status::failed_precondition(format!(
        "Carry-forward target account {} no longer exists in this profile; change the destination that uses it",
        target.join("/")
    ))
}

/// Openings of the financial year `period` belongs to, from its carry-forward
/// tables. `None` when the profile has no carry-forward tables filled in.
pub(super) async fn year_openings(
    tx: &mut Transaction<'_, Postgres>,
    period: &PeriodContext,
) -> Result<Option<YearOpenings>, Status> {
    let transfers = load_transfers(tx, period.schema_id, &period.profile_name).await?;
    if transfers.is_empty() {
        return Ok(None);
    }
    let denominations = load_account_denomination_currencies(tx, period).await?;
    let mut openings = YearOpenings::default();
    for transfer in &transfers {
        let lines = if transfer.stored() {
            stored_lines(transfer, &period.currency, &denominations)?
        } else {
            let source = read_source(tx, transfer, period).await?;
            resolve(transfer, &source, &period.currency, &denominations)?.lines
        };
        for line in lines {
            let mut book = match openings.book.get(&line.target) {
                Some(book) => *book,
                None => zero_money(&period.currency)?,
            };
            add(&mut book, line.amount)?;
            openings.book.insert(line.target.clone(), book);
            if let Some(quantity) = line.quantity.filter(|quantity| !quantity.is_zero()) {
                let key = (line.target, quantity.currency().iso_alpha_code.to_string());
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

/// Recomputes what a profile's destinations carry: stored while their
/// predecessor year is closed, cleared while it is open.
async fn refresh(tx: &mut Transaction<'_, Postgres>, schema_id: i64) -> Result<(), Status> {
    let Some(year) = profile_year(tx, schema_id).await? else {
        return Ok(());
    };
    let transfers = load_transfers(tx, schema_id, &year.profile_name).await?;
    validate(tx, &year, &transfers).await?;
    store(tx, &year, &transfers).await
}

async fn store(
    tx: &mut Transaction<'_, Postgres>,
    year: &PeriodContext,
    transfers: &[Transfer],
) -> Result<(), Status> {
    let denominations = load_account_denomination_currencies(tx, year).await?;
    for transfer in transfers {
        let closed = match transfer.source_period_id {
            Some(source_id) => load_period_context(tx, source_id).await?.status == PeriodStatus::Closed,
            None => false,
        };
        if !closed {
            clear(tx, transfer).await?;
            continue;
        }
        let source = read_source(tx, transfer, year).await?;
        let resolved = resolve(transfer, &source, &year.currency, &denominations)?;
        for line in &resolved.lines {
            let from = line
                .inputs
                .iter()
                .map(|input| format!("{} {}", input.account, input.balance))
                .collect::<Vec<_>>()
                .join("; ");
            sqlx::query(
                r#"UPDATE accounting_carry_forward_destinations
                   SET stored_amount = $2, stored_quantity = $3, stored_from = $4, stored_at = CURRENT_TIMESTAMP
                   WHERE id = $1
                     AND (stored_at IS NULL OR stored_amount IS DISTINCT FROM $2
                          OR stored_quantity IS DISTINCT FROM $3 OR stored_from IS DISTINCT FROM $4)"#,
            )
            .bind(line.destination_id)
            .bind(*line.amount.amount())
            .bind(line.quantity.map(|quantity| *quantity.amount()))
            .bind(&from)
            .execute(&mut **tx)
            .await
            .map_err(write_error)?;
        }
    }
    Ok(())
}

async fn clear(tx: &mut Transaction<'_, Postgres>, transfer: &Transfer) -> Result<(), Status> {
    let ids = transfer
        .values
        .iter()
        .flat_map(|value| &value.destinations)
        .map(|destination| destination.id)
        .collect::<Vec<_>>();
    sqlx::query(
        r#"UPDATE accounting_carry_forward_destinations
           SET stored_amount = NULL, stored_quantity = NULL, stored_from = NULL, stored_at = NULL
           WHERE id = ANY($1) AND stored_at IS NOT NULL"#,
    )
    .bind(&ids)
    .execute(&mut **tx)
    .await
    .map_err(write_error)?;
    Ok(())
}

/// Stores what every transfer reading `period_id` carries, now that the year
/// has closed. A transfer that cannot be calculated keeps no stored values, so
/// its own year shows the problem instead of blocking this close.
pub(crate) async fn store_after_close(
    tx: &mut Transaction<'_, Postgres>,
    period_id: i64,
) -> Result<(), Status> {
    let schemas: Vec<i64> = sqlx::query_scalar(
        "SELECT DISTINCT schema_id FROM accounting_carry_forward_transfers WHERE source_period_id = $1 AND deleted = FALSE",
    )
    .bind(period_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(read_error)?;
    for schema_id in schemas {
        let Some(year) = profile_year(tx, schema_id).await? else {
            continue;
        };
        sqlx::query("SAVEPOINT carry_forward_store").execute(&mut **tx).await.map_err(write_error)?;
        let stored = match load_transfers(tx, schema_id, &year.profile_name).await {
            Ok(transfers) => store(tx, &year, &transfers).await,
            Err(error) => Err(error),
        };
        match stored {
            Ok(()) => {
                sqlx::query("RELEASE SAVEPOINT carry_forward_store").execute(&mut **tx).await.map_err(write_error)?;
            }
            Err(error) => {
                sqlx::query("ROLLBACK TO SAVEPOINT carry_forward_store").execute(&mut **tx).await.map_err(write_error)?;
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

/// Clears what every transfer reading `period_id` stored at its close, now
/// that the year is open again, so the years it opens calculate live until it
/// closes once more.
pub(crate) async fn clear_after_reopen(
    tx: &mut Transaction<'_, Postgres>,
    period_id: i64,
) -> Result<(), Status> {
    sqlx::query(
        r#"UPDATE accounting_carry_forward_destinations
           SET stored_amount = NULL, stored_quantity = NULL, stored_from = NULL, stored_at = NULL
           WHERE stored_at IS NOT NULL
             AND value_id IN (SELECT id FROM accounting_carry_forward_values
                              WHERE transfer_id IN (SELECT id FROM accounting_carry_forward_transfers WHERE source_period_id = $1))"#,
    )
    .bind(period_id)
    .execute(&mut **tx)
    .await
    .map_err(write_error)?;
    Ok(())
}

/// Locks the financial year whose carry-forward tables are about to change.
async fn guard_change(tx: &mut Transaction<'_, Postgres>, schema_id: i64) -> Result<(), Status> {
    super::super::lifecycle::lock_schema_periods_shared(tx, schema_id).await?;
    super::super::lifecycle::ensure_profile_unapproved(tx, schema_id, "changed").await?;
    let year = profile_year(tx, schema_id).await?.ok_or_else(|| {
        Status::failed_precondition("Configure this profile's financial year before its carry-forward")
    })?;
    lock_carry_forward_rules(tx, year.id).await?;
    super::super::closing::ensure_openings_mutable(tx, year.id).await?;
    ensure_target_is_mutable(&year)
}

fn blank(value: Option<&prost_types::Value>) -> bool {
    match value.and_then(|value| value.kind.as_ref()) {
        None | Some(prost_types::value::Kind::NullValue(_)) => true,
        Some(prost_types::value::Kind::StringValue(text)) => text.trim().is_empty(),
        _ => false,
    }
}

/// Normalizes input before a carry-forward row is written: stored values are
/// the server's, and a new transfer reads the year's configured predecessor
/// unless another one is given.
pub(crate) async fn row_input(
    pool: &PgPool,
    table_name: &str,
    schema_id: i64,
    mutation: RowMutation,
    data: &mut PhysicalRow<prost_types::Value>,
) -> Result<(), Status> {
    if table_name == DESTINATIONS {
        if let Some(column) = STORED_COLUMNS.iter().find(|column| data.contains_key(**column)) {
            return Err(invalid(format!("{column} is calculated by the server and cannot be written")));
        }
    }
    if table_name == TRANSFERS && mutation == RowMutation::Insert && blank(data.get("source_period_id")) {
        let previous: Option<Option<i64>> = sqlx::query_scalar(
            "SELECT previous_period_id FROM accounting_periods WHERE schema_id = $1 AND financial_year_id IS NULL",
        )
        .bind(schema_id)
        .fetch_optional(pool)
        .await
        .map_err(read_error)?;
        if let Some(Some(previous)) = previous {
            data.insert(
                "source_period_id".into(),
                prost_types::Value { kind: Some(prost_types::value::Kind::StringValue(previous.to_string())) },
            );
        }
    }
    Ok(())
}

/// Row hook of the three carry-forward tables.
pub(crate) async fn row<O>(
    tx: &mut Transaction<'_, Postgres>,
    phase: RowPhase,
    context: &RowContext<'_, O>,
) -> Result<(), Status> {
    match phase {
        RowPhase::BeforeWrite => guard_change(tx, context.table.schema_id).await,
        RowPhase::AfterWrite => refresh(tx, context.table.schema_id).await,
    }
}

fn report_class(class: StatementClass) -> ReportStatementClass {
    match class {
        StatementClass::Assets => ReportStatementClass::Assets,
        StatementClass::EquityAndLiabilities => ReportStatementClass::EquityAndLiabilities,
        StatementClass::Expenses => ReportStatementClass::Expenses,
        StatementClass::Revenue => ReportStatementClass::Revenue,
    }
}

fn report_line(
    transfer: &Transfer,
    value: &ValueRule,
    destination: &Destination,
    line: &Line,
    currency: &str,
) -> Result<CarryForwardLine, Status> {
    let mut report = CarryForwardLine {
        transfer_id: transfer.id,
        value_id: value.id,
        destination_id: destination.id,
        target_account: external_account(destination.target.clone())?,
        currency: currency.to_string(),
        amount: money_text(line.amount),
        inputs: line.inputs.clone(),
        stored_at: destination.stored.as_ref().map(|stored| stored.at.to_string()).unwrap_or_default(),
        ..Default::default()
    };
    match &value.value {
        Value::Balance { source } => {
            report.kind = CarryForwardValueKind::Balance.into();
            report.source_account = external_account(source.clone())?;
        }
        Value::Result { classes } => {
            report.kind = CarryForwardValueKind::Result.into();
            report.result_classes = classes.iter().map(|class| report_class(*class).into()).collect();
        }
        Value::Manual { amount, quantity } => {
            report.kind = CarryForwardValueKind::Manual.into();
            report.manual_amount = amount.normalize().to_string();
            report.manual_quantity = quantity.map(|quantity| quantity.normalize().to_string()).unwrap_or_default();
        }
    }
    let (share, amount) = match destination.share {
        Share::Whole => (CarryForwardShare::Whole, String::new()),
        Share::Fixed(amount) => (CarryForwardShare::Fixed, amount.normalize().to_string()),
        Share::Percent(percent) => (CarryForwardShare::Percent, percent.normalize().to_string()),
        Share::Rest => (CarryForwardShare::Rest, String::new()),
    };
    report.share = share.into();
    report.share_amount = amount;
    if let Some(quantity) = line.quantity {
        report.denomination_currency = quantity.currency().iso_alpha_code.to_string();
        report.quantity = money_text(quantity);
    }
    Ok(report)
}

async fn carry_forward_report(
    tx: &mut Transaction<'_, Postgres>,
    year: &PeriodContext,
) -> Result<ListCarryForwardResponse, Status> {
    let transfers = load_transfers(tx, year.schema_id, &year.profile_name).await?;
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
        let source = read_source(tx, transfer, year).await?;
        let live = resolve(transfer, &source, &year.currency, &denominations)?;
        let stored = if transfer.stored() {
            Some(stored_lines(transfer, &year.currency, &denominations)?)
        } else {
            None
        };
        for value in &transfer.values {
            for destination in &value.destinations {
                let mut line = live
                    .lines
                    .iter()
                    .find(|line| line.destination_id == destination.id)
                    .cloned()
                    .ok_or_else(|| crate::error::internal("Carry-forward destination was not resolved"))?;
                if let Some(stored_line) = stored
                    .as_ref()
                    .and_then(|lines| lines.iter().find(|line| line.destination_id == destination.id))
                {
                    line.amount = stored_line.amount;
                    line.quantity = stored_line.quantity;
                }
                add(&mut total, line.amount)?;
                response.lines.push(report_line(transfer, value, destination, &line, &year.currency)?);
            }
        }
        response.sources.push(CarryForwardSource {
            transfer_id: transfer.id,
            source_period_id: transfer.source_period_id.unwrap_or_default(),
            source_profile_name: source_period
                .as_ref()
                .map(|period| period.profile_name.clone())
                .unwrap_or_default(),
            status: match &source_period {
                Some(period) if period.status != PeriodStatus::Closed => OpeningBalanceStatus::Provisional,
                _ => OpeningBalanceStatus::Final,
            }
            .into(),
            conversion_rate: transfer.rate.map(|rate| rate.normalize().to_string()).unwrap_or_default(),
            left_behind_balances: live
                .left_behind
                .iter()
                .map(|(path, balance)| -> Result<_, Status> {
                    Ok(LeftBehindBalance {
                        source_account: external_account(path.clone())?,
                        currency: source.currency.clone(),
                        balance: money_text(*balance),
                    })
                })
                .collect::<Result<_, _>>()?,
            left_behind_quantities: live
                .left_quantities
                .iter()
                .map(|((path, denomination), quantity)| -> Result<_, Status> {
                    Ok(LeftBehindQuantity {
                        source_account: external_account(path.clone())?,
                        denomination_currency: denomination.clone(),
                        quantity: quantity.normalize().to_string(),
                    })
                })
                .collect::<Result<_, _>>()?,
            accounts_used_twice: live
                .used_twice
                .iter()
                .cloned()
                .map(external_account)
                .collect::<Result<_, _>>()?,
        });
        for (value_id, value, unassigned) in &live.split_issues {
            response.split_issues.push(CarryForwardSplitIssue {
                value_id: *value_id,
                value: money_text(*value),
                unassigned: money_text(*unassigned),
            });
        }
    }
    response.opening_total = money_text(total);
    Ok(response)
}

pub async fn list_carry_forward(
    db_pool: &PgPool,
    request: ListCarryForwardRequest,
) -> Result<ListCarryForwardResponse, Status> {
    validate_period_id(request.target_period_id)?;
    crate::modules::accounting::require_enabled_anywhere(db_pool).await?;
    let mut tx = db_pool.begin().await.map_err(internal_start)?;
    let year_id = super::super::closing::opening_period_id(&mut tx, request.target_period_id).await?;
    let year = load_period_context(&mut tx, year_id).await?;
    // A period inside a year opens from the one before it, not from transfers.
    let report = if profile_year(&mut tx, year.schema_id).await?.is_some_and(|annual| annual.id == year.id) {
        carry_forward_report(&mut tx, &year).await?
    } else {
        ListCarryForwardResponse { target_period_id: year.id, currency: year.currency.clone(), ..Default::default() }
    };
    tx.commit().await.map_err(internal_commit)?;
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn eur(value: i64) -> IsoMoney {
        money_from_decimal(Decimal::from(value), "EUR").unwrap()
    }

    fn cents(value: i64) -> IsoMoney {
        money_from_decimal(Decimal::new(value, 2), "EUR").unwrap()
    }

    fn path(segments: &[&str]) -> Vec<String> {
        segments.iter().map(|segment| (*segment).to_string()).collect()
    }

    fn destination(id: i64, target: &[&str], share: Share) -> Destination {
        Destination { id, target: path(target), share, stored: None }
    }

    fn value(id: i64, value: Value, destinations: Vec<Destination>) -> ValueRule {
        ValueRule { id, value, destinations }
    }

    fn transfer(values: Vec<ValueRule>) -> Transfer {
        Transfer { id: 1, source_period_id: Some(7), rate: None, rate_reason: None, values }
    }

    fn balance(source: &[&str]) -> Value {
        Value::Balance { source: path(source) }
    }

    fn source(aggregates: &[(&[&str], i64)]) -> SourceData {
        let aggregates = aggregates
            .iter()
            .map(|(account, amount)| (path(account), eur(*amount)))
            .collect::<BTreeMap<_, _>>();
        SourceData {
            currency: "EUR".into(),
            direct: direct_account_balances(&aggregates).unwrap(),
            aggregates,
            quantities: BTreeMap::new(),
            classes: Classes(BTreeMap::from([
                (path(&["211"]), StatementClass::Assets),
                (path(&["501"]), StatementClass::Expenses),
                (path(&["602"]), StatementClass::Revenue),
            ])),
        }
    }

    fn eur_targets(targets: &[&[&str]]) -> BTreeMap<Vec<String>, String> {
        targets.iter().map(|target| (path(target), "EUR".to_string())).collect()
    }

    fn amounts(resolved: &Resolved) -> Vec<(Vec<String>, IsoMoney)> {
        resolved.lines.iter().map(|line| (line.target.clone(), line.amount)).collect()
    }

    #[test]
    fn a_split_takes_fixed_and_percent_parts_and_the_rest_takes_rounding() {
        let rules = transfer(vec![value(1, balance(&["311"]), vec![
            destination(1, &["311", "01"], Share::Fixed(Decimal::from(600))),
            destination(2, &["311", "02"], Share::Percent(Decimal::from(33))),
            destination(3, &["311", "03"], Share::Rest),
        ])]);
        let targets = eur_targets(&[&["311", "01"], &["311", "02"], &["311", "03"]]);

        let resolved = resolve(&rules, &source(&[(&["311"], 1001)]), "EUR", &targets).unwrap();

        assert_eq!(amounts(&resolved), vec![
            (path(&["311", "01"]), eur(600)),
            (path(&["311", "02"]), cents(33033)),
            (path(&["311", "03"]), cents(7067)),
        ]);
        assert!(resolved.split_issues.is_empty());
    }

    #[test]
    fn a_fixed_part_follows_the_sign_of_a_credit_value() {
        let rules = transfer(vec![value(1, balance(&["321"]), vec![
            destination(1, &["321", "01"], Share::Fixed(Decimal::from(300))),
            destination(2, &["321", "02"], Share::Rest),
        ])]);
        let targets = eur_targets(&[&["321", "01"], &["321", "02"]]);

        let resolved = resolve(&rules, &source(&[(&["321"], -1000)]), "EUR", &targets).unwrap();

        assert_eq!(amounts(&resolved), vec![(path(&["321", "01"]), eur(-300)), (path(&["321", "02"]), eur(-700))]);
    }

    #[test]
    fn parts_that_do_not_take_the_whole_value_are_reported() {
        let rules = transfer(vec![value(4, balance(&["311"]), vec![
            destination(1, &["311"], Share::Fixed(Decimal::from(200))),
        ])]);

        let resolved = resolve(&rules, &source(&[(&["311"], 1000)]), "EUR", &eur_targets(&[&["311"]])).unwrap();

        assert_eq!(resolved.split_issues, vec![(4, eur(1000), eur(800))]);
    }

    #[test]
    fn a_result_sums_the_chosen_classes_and_nothing_is_left_behind_or_used_twice() {
        let result = Value::Result { classes: vec![StatementClass::Expenses, StatementClass::Revenue] };
        let rules = transfer(vec![
            value(1, result, vec![destination(1, &["431"], Share::Whole)]),
            value(2, balance(&["211"]), vec![destination(2, &["211"], Share::Whole)]),
        ]);
        let data = source(&[(&["211"], 1000), (&["501"], 900), (&["501", "01"], 200), (&["602"], -1400)]);

        let resolved = resolve(&rules, &data, "EUR", &eur_targets(&[&["431"], &["211"]])).unwrap();

        assert_eq!(amounts(&resolved), vec![(path(&["431"]), eur(-500)), (path(&["211"]), eur(1000))]);
        assert!(resolved.left_behind.is_empty());
        assert!(resolved.used_twice.is_empty());
    }

    #[test]
    fn an_account_without_a_value_is_left_behind_and_overlaps_are_used_twice() {
        let rules = transfer(vec![
            value(1, balance(&["311"]), vec![destination(1, &["311"], Share::Whole)]),
            value(2, balance(&["311", "01"]), vec![destination(2, &["315"], Share::Whole)]),
        ]);
        let data = source(&[(&["022"], 300), (&["311"], 500), (&["311", "01"], 500)]);

        let resolved = resolve(&rules, &data, "EUR", &eur_targets(&[&["311"], &["315"]])).unwrap();

        assert_eq!(resolved.left_behind, vec![(path(&["022"]), eur(300))]);
        assert_eq!(resolved.used_twice, BTreeSet::from([path(&["311", "01"])]));
    }

    #[test]
    fn a_conversion_rate_converts_book_values_but_not_manual_amounts() {
        let mut rules = transfer(vec![
            value(1, balance(&["211"]), vec![destination(1, &["211"], Share::Whole)]),
            value(2, Value::Manual { amount: Decimal::from(5), quantity: None }, vec![
                destination(2, &["411"], Share::Whole),
            ]),
        ]);
        rules.rate = Some(Decimal::new(251, 1));
        let mut data = source(&[(&["211"], 251_000)]);
        data.currency = "CZK".into();

        let resolved = resolve(&rules, &data, "EUR", &eur_targets(&[&["211"], &["411"]])).unwrap();

        assert_eq!(amounts(&resolved), vec![(path(&["211"]), eur(10_000)), (path(&["411"]), eur(5))]);
    }

    #[test]
    fn foreign_quantities_split_with_the_book_value_and_land_only_on_their_currency() {
        let rules = transfer(vec![value(1, balance(&["221"]), vec![
            destination(1, &["221", "01"], Share::Percent(Decimal::from(40))),
            destination(2, &["221", "02"], Share::Rest),
        ])]);
        let mut data = source(&[(&["221"], 1000)]);
        data.quantities.insert(
            (path(&["221"]), "CZK".into()),
            money_from_decimal(Decimal::from(25_000), "CZK").unwrap(),
        );
        let denominations = BTreeMap::from([
            (path(&["221", "01"]), "CZK".to_string()),
            (path(&["221", "02"]), "EUR".to_string()),
        ]);

        let resolved = resolve(&rules, &data, "EUR", &denominations).unwrap();

        assert_eq!(resolved.lines[0].quantity, Some(money_from_decimal(Decimal::from(10_000), "CZK").unwrap()));
        assert_eq!(resolved.lines[1].quantity, None);
        assert_eq!(
            resolved.left_quantities,
            BTreeMap::from([((path(&["221"]), "CZK".to_string()), Decimal::from(15_000))])
        );
    }

    fn manual(quantity: Option<i64>, first: &[&str], second: &[&str]) -> Transfer {
        let entered = Value::Manual { amount: Decimal::from(1000), quantity: quantity.map(Decimal::from) };
        transfer(vec![value(1, entered, vec![
            destination(1, first, Share::Percent(Decimal::from(40))),
            destination(2, second, Share::Rest),
        ])])
    }

    fn kept_in() -> BTreeMap<Vec<String>, String> {
        BTreeMap::from([
            (path(&["211"]), "EUR".to_string()),
            (path(&["221", "01"]), "CZK".to_string()),
            (path(&["221", "02"]), "CZK".to_string()),
            (path(&["222"]), "USD".to_string()),
        ])
    }

    #[test]
    fn a_manual_quantity_splits_over_destinations_kept_in_its_currency() {
        let rules = manual(Some(25_000), &["221", "01"], &["221", "02"]);

        let resolved = resolve(&rules, &source(&[]), "EUR", &kept_in()).unwrap();

        let czk = |amount: i64| money_from_decimal(Decimal::from(amount), "CZK").unwrap();
        assert_eq!(
            resolved.lines.iter().map(|line| line.quantity).collect::<Vec<_>>(),
            vec![Some(czk(10_000)), Some(czk(15_000))]
        );
        assert!(resolved.left_quantities.is_empty());
    }

    #[test]
    fn a_manual_quantity_needs_destinations_kept_in_one_foreign_currency() {
        let refused = [
            manual(Some(500), &["211"], &["211"]),
            manual(Some(500), &["211"], &["221", "01"]),
            manual(None, &["221", "01"], &["221", "02"]),
            manual(None, &["211"], &["221", "01"]),
            manual(Some(500), &["221", "01"], &["222"]),
        ];
        for rules in refused {
            let error = resolve(&rules, &source(&[]), "EUR", &kept_in()).err().unwrap();
            assert_eq!(error.code(), tonic::Code::InvalidArgument);
        }
        assert!(resolve(&manual(None, &["211"], &["211"]), &source(&[]), "EUR", &kept_in()).is_ok());
    }

    #[test]
    fn a_first_year_opens_from_manual_values() {
        let mut rules = transfer(vec![
            value(1, Value::Manual { amount: Decimal::from(1500), quantity: None }, vec![
                destination(1, &["211"], Share::Whole),
            ]),
            value(2, Value::Manual { amount: Decimal::from(-1500), quantity: None }, vec![
                destination(2, &["411"], Share::Whole),
            ]),
        ]);
        rules.source_period_id = None;

        let resolved = resolve(&rules, &SourceData::empty("EUR"), "EUR", &eur_targets(&[&["211"], &["411"]])).unwrap();

        assert_eq!(amounts(&resolved), vec![(path(&["211"]), eur(1500)), (path(&["411"]), eur(-1500))]);
    }

    #[test]
    fn values_and_shares_are_parsed_strictly() {
        assert_eq!(parse_value(1, "balance", Some("311".into()), [false; 4], None, None).unwrap(), balance(&["311"]));
        assert!(parse_value(1, "balance", None, [false; 4], None, None).is_err());
        assert!(parse_value(1, "balance", Some("311".into()), [true, false, false, false], None, None).is_err());
        assert!(parse_value(1, "result", Some(String::new()), [false; 4], None, None).is_err());
        assert_eq!(
            parse_value(1, "result", Some(" ".into()), [false, false, true, true], None, None).unwrap(),
            Value::Result { classes: vec![StatementClass::Expenses, StatementClass::Revenue] }
        );
        assert!(parse_value(1, "manual", None, [false; 4], None, None).is_err());
        assert!(parse_value(1, "other", None, [false; 4], None, None).is_err());
        assert_eq!(parse_share(1, "whole", None).unwrap(), Share::Whole);
        assert!(parse_share(1, "whole", Some(Decimal::ONE)).is_err());
        assert!(parse_share(1, "fixed", Some(Decimal::ZERO)).is_err());
        assert!(parse_share(1, "percent", Some(Decimal::from(101))).is_err());
    }

    #[test]
    fn destinations_of_one_value_must_fit_together() {
        let whole_and_more = value(1, balance(&["311"]), vec![
            destination(1, &["311"], Share::Whole),
            destination(2, &["315"], Share::Rest),
        ]);
        let percent_without_rest = value(2, balance(&["311"]), vec![
            destination(1, &["311"], Share::Percent(Decimal::from(50))),
        ]);
        let two_rests = value(3, balance(&["311"]), vec![
            destination(1, &["311"], Share::Rest),
            destination(2, &["315"], Share::Rest),
        ]);
        for invalid in [whole_and_more, percent_without_rest, two_rests] {
            assert!(validate_destinations(&invalid).is_err());
        }
        assert!(validate_destinations(&value(4, balance(&["311"]), vec![
            destination(1, &["311"], Share::Percent(Decimal::from(50))),
            destination(2, &["315"], Share::Rest),
        ]))
        .is_ok());
    }
}
