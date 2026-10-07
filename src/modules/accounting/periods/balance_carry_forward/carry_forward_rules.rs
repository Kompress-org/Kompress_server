//! Opens a new financial year from rules of the form `value -> account`.
//!
//! A value is read from the predecessor year or entered by the user, and lands
//! on one account of the new year. An account without a rule opens at zero.
//! Checks never stop the year from opening: every line shows where its value
//! came from, and anything left behind, used twice or unbalanced is reported.

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};

use common::proto::komp_ac::accounting::{
    CarryForwardInput, CarryForwardLine, CarryForwardValueKind, DeleteCarryForwardRuleRequest,
    DeleteCarryForwardRuleResponse, LeftBehindBalance, LeftBehindQuantity, ListCarryForwardRequest,
    ListCarryForwardResponse, OpeningBalanceStatus, SaveCarryForwardRuleRequest,
};
use rust_decimal::Decimal;
use sqlx::{PgPool, Postgres, Row, Transaction};
use tonic::Status;
use uuid::Uuid;

use super::{
    DenominationBalanceKey, PeriodContext, PeriodStatus, account_aggregate_balances,
    account_denomination_balances, account_denomination_currency, direct_account_balances,
    ensure_target_is_mutable, external_account, internal_commit, internal_start,
    load_account_denomination_currencies, load_period_context, lock_carry_forward_rules,
    money_text, parsed_segments, paths_overlap, row_error, validate_period_id, zero_money,
};
use crate::column_types::money::{IsoMoney, add_money, money_from_decimal, parse_decimal_exact};

#[derive(Clone, Copy, Debug, PartialEq, Eq, sqlx::Type)]
#[sqlx(type_name = "text", rename_all = "snake_case", no_pg_array)]
enum ValueKind {
    Balance,
    Manual,
}

/// What a rule carries into the new year.
#[derive(Clone, Debug, PartialEq)]
pub(super) enum Value {
    /// Closing balance of a predecessor account, including its subaccounts.
    Balance { source: Vec<String> },
    /// Amount entered by the user. The quantity belongs to a target account
    /// kept in a foreign currency.
    Manual { amount: Decimal, quantity: Option<Decimal> },
}

#[derive(Clone, Debug)]
pub(super) struct Rule {
    id: i64,
    value: Value,
    target: Vec<String>,
    created_at: jiff::Timestamp,
    created_by_user_id: Uuid,
}

impl Rule {
    pub(super) fn reads_predecessor(&self) -> bool {
        matches!(self.value, Value::Balance { .. })
    }

    fn source(&self) -> Option<&[String]> {
        match &self.value {
            Value::Balance { source } => Some(source),
            Value::Manual { .. } => None,
        }
    }
}

/// Whether `target` opens from rules. Only a new financial year does: its
/// predecessor belongs to another profile with its own account tree. Periods
/// inside one profile continue by account path.
pub(super) fn opens_from_rules(target: &PeriodContext, predecessor: &PeriodContext) -> bool {
    target.schema_id != predecessor.schema_id
}

pub(super) fn missing_target(target: &[String]) -> Status {
    Status::failed_precondition(format!(
        "Carry-forward target account {} no longer exists in this profile; change the rule that uses it",
        target.join("/")
    ))
}

/// Rules of the financial year that `period_id` belongs to.
pub(super) async fn load_rules(
    tx: &mut Transaction<'_, Postgres>,
    period_id: i64,
) -> Result<Vec<Rule>, Status> {
    let year_id = super::super::closing::opening_period_id(tx, period_id).await?;
    let rows = sqlx::query(
        r#"SELECT id, value_kind, source_account_segments, manual_amount, manual_quantity,
                  target_account_segments, created_at, created_by_user_id
           FROM accounting_carry_forward_rules
           WHERE target_period_id = $1
           ORDER BY id"#,
    )
    .bind(year_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to read carry-forward rules: {error}")))?;
    rows.iter().map(read_rule).collect()
}

fn read_rule(row: &sqlx::postgres::PgRow) -> Result<Rule, Status> {
    let id: i64 = row.try_get("id").map_err(row_error)?;
    let kind: ValueKind = row.try_get("value_kind").map_err(row_error)?;
    let source: Option<Vec<String>> = row.try_get("source_account_segments").map_err(row_error)?;
    let amount: Option<Decimal> = row.try_get("manual_amount").map_err(row_error)?;
    let quantity: Option<Decimal> = row.try_get("manual_quantity").map_err(row_error)?;
    let value = match (kind, source, amount, quantity) {
        (ValueKind::Balance, Some(source), None, None) => Value::Balance { source },
        (ValueKind::Manual, None, Some(amount), quantity) => Value::Manual { amount, quantity },
        _ => {
            return Err(crate::error::data_loss(format!(
                "Carry-forward rule {id} does not match its value kind"
            )));
        }
    };
    Ok(Rule {
        id,
        value,
        target: row.try_get("target_account_segments").map_err(row_error)?,
        created_at: row
            .try_get::<jiff_sqlx::Timestamp, _>("created_at")
            .map_err(row_error)?
            .to_jiff(),
        created_by_user_id: row.try_get("created_by_user_id").map_err(row_error)?,
    })
}

/// Book value the rule carries, in the profile currency.
fn book_value(
    rule: &Rule,
    aggregates: &BTreeMap<Vec<String>, IsoMoney>,
    currency: &str,
) -> Result<IsoMoney, Status> {
    match &rule.value {
        Value::Balance { source } => match aggregates.get(source) {
            Some(balance) => Ok(*balance),
            None => zero_money(currency),
        },
        Value::Manual { amount, .. } => {
            money_from_decimal(*amount, currency).map_err(crate::error::internal)
        }
    }
}

/// Foreign-currency quantity the rule carries, or `None` when the target
/// account is kept in the profile currency. A predecessor quantity in another
/// currency than the target's cannot land there and is left behind.
fn quantity_value(
    rule: &Rule,
    quantities: &BTreeMap<DenominationBalanceKey, IsoMoney>,
    target_denomination: &str,
    currency: &str,
) -> Result<Option<IsoMoney>, Status> {
    if target_denomination == currency {
        return Ok(None);
    }
    let mut total = zero_money(target_denomination)?;
    match &rule.value {
        Value::Balance { source } => {
            for ((path, denomination), quantity) in quantities {
                if denomination == target_denomination && path.starts_with(source) {
                    total = add_money(total, *quantity).map_err(crate::error::internal)?;
                }
            }
        }
        Value::Manual { quantity: Some(quantity), .. } => {
            total = money_from_decimal(*quantity, target_denomination).map_err(crate::error::internal)?;
        }
        Value::Manual { quantity: None, .. } => {}
    }
    Ok(Some(total))
}

/// Book value each target account receives directly, before rolling up.
/// Several rules may land on one account.
pub(super) fn book_openings(
    rules: &[Rule],
    aggregates: &BTreeMap<Vec<String>, IsoMoney>,
    currency: &str,
) -> Result<BTreeMap<Vec<String>, IsoMoney>, Status> {
    let mut openings = BTreeMap::new();
    for rule in rules {
        let value = book_value(rule, aggregates, currency)?;
        let opening = openings.entry(rule.target.clone()).or_insert(zero_money(currency)?);
        *opening = add_money(*opening, value).map_err(crate::error::internal)?;
    }
    Ok(openings)
}

/// Foreign-currency quantity each target account receives.
pub(super) fn quantity_openings(
    rules: &[Rule],
    quantities: &BTreeMap<DenominationBalanceKey, IsoMoney>,
    target_denominations: &BTreeMap<Vec<String>, String>,
    currency: &str,
) -> Result<BTreeMap<DenominationBalanceKey, IsoMoney>, Status> {
    let mut openings = BTreeMap::<DenominationBalanceKey, IsoMoney>::new();
    for rule in rules {
        let denomination = target_denominations
            .get(&rule.target)
            .ok_or_else(|| missing_target(&rule.target))?;
        let Some(quantity) = quantity_value(rule, quantities, denomination, currency)? else {
            continue;
        };
        if quantity.is_zero() {
            continue;
        }
        match openings.entry((rule.target.clone(), denomination.clone())) {
            Entry::Occupied(mut entry) => {
                let total = add_money(*entry.get(), quantity).map_err(crate::error::internal)?;
                entry.insert(total);
            }
            Entry::Vacant(entry) => {
                entry.insert(quantity);
            }
        }
    }
    Ok(openings)
}

/// Predecessor value posted directly to an account that no rule reads.
fn left_behind_balances(
    rules: &[Rule],
    direct: &BTreeMap<Vec<String>, IsoMoney>,
) -> Vec<(Vec<String>, IsoMoney)> {
    direct
        .iter()
        .filter(|(path, balance)| {
            !balance.is_zero()
                && !rules
                    .iter()
                    .filter_map(Rule::source)
                    .any(|source| path.starts_with(source))
        })
        .map(|(path, balance)| (path.clone(), *balance))
        .collect()
}

/// Predecessor quantity that no rule carries to an account of its currency.
fn left_behind_quantities(
    rules: &[Rule],
    quantities: &BTreeMap<DenominationBalanceKey, IsoMoney>,
    target_denominations: &BTreeMap<Vec<String>, String>,
) -> Vec<(DenominationBalanceKey, IsoMoney)> {
    quantities
        .iter()
        .filter(|((path, currency), quantity)| {
            !quantity.is_zero()
                && !rules.iter().any(|rule| {
                    rule.source().is_some_and(|source| path.starts_with(source))
                        && target_denominations.get(&rule.target) == Some(currency)
                })
        })
        .map(|(key, quantity)| (key.clone(), *quantity))
        .collect()
}

/// Predecessor accounts read by more than one rule, so their value is carried
/// more than once.
fn accounts_used_twice(rules: &[Rule]) -> BTreeSet<Vec<String>> {
    let sources = rules.iter().filter_map(Rule::source).collect::<Vec<_>>();
    let mut shared = BTreeSet::new();
    for (index, left) in sources.iter().enumerate() {
        for right in &sources[index + 1..] {
            if paths_overlap(left, right) {
                let deeper = if left.len() >= right.len() { left } else { right };
                shared.insert(deeper.to_vec());
            }
        }
    }
    shared
}

/// Predecessor accounts that make up a balance value, with what each holds.
fn balance_inputs(
    source: &[String],
    direct: &BTreeMap<Vec<String>, IsoMoney>,
    quantities: &BTreeMap<DenominationBalanceKey, IsoMoney>,
    currency: &str,
) -> Result<Vec<CarryForwardInput>, Status> {
    let mut inputs = BTreeMap::<Vec<String>, CarryForwardInput>::new();
    for (path, balance) in direct {
        if path.starts_with(source) && !balance.is_zero() {
            inputs.insert(path.clone(), CarryForwardInput {
                account: external_account(path.clone())?,
                balance: money_text(*balance),
                ..Default::default()
            });
        }
    }
    for ((path, denomination), quantity) in quantities {
        if !path.starts_with(source) || quantity.is_zero() {
            continue;
        }
        let input = match inputs.entry(path.clone()) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => entry.insert(CarryForwardInput {
                account: external_account(path.clone())?,
                balance: money_text(zero_money(currency)?),
                ..Default::default()
            }),
        };
        input.denomination_currency = denomination.clone();
        input.quantity = money_text(*quantity);
    }
    Ok(inputs.into_values().collect())
}

/// The predecessor year the rules read from. `None` while the year has no
/// predecessor in another profile.
async fn predecessor_year(
    tx: &mut Transaction<'_, Postgres>,
    target: &PeriodContext,
) -> Result<Option<PeriodContext>, Status> {
    let Some(previous_period_id) = target.previous_period_id else {
        return Ok(None);
    };
    let previous = load_period_context(tx, previous_period_id).await?;
    if !opens_from_rules(target, &previous) {
        return Ok(None);
    }
    if previous.currency != target.currency {
        return Err(crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-template-c3a60a15ca82", &[("v0", format!("{}", previous.currency)), ("v1", format!("{}", target.currency))]));
    }
    Ok(Some(previous))
}

async fn carry_forward_report(
    tx: &mut Transaction<'_, Postgres>,
    target: &PeriodContext,
) -> Result<ListCarryForwardResponse, Status> {
    let rules = load_rules(tx, target.id).await?;
    let predecessor = predecessor_year(tx, target).await?;
    let target_denominations = load_account_denomination_currencies(tx, target).await?;
    let (aggregates, quantities) = match &predecessor {
        Some(source) => (
            account_aggregate_balances(tx, source.clone()).await?,
            account_denomination_balances(tx, source.clone()).await?,
        ),
        None => (BTreeMap::new(), BTreeMap::new()),
    };
    let direct = direct_account_balances(&aggregates)?;

    let mut lines = Vec::with_capacity(rules.len());
    let mut opening_total = zero_money(&target.currency)?;
    let mut missing_target_accounts = Vec::new();
    for rule in &rules {
        let amount = book_value(rule, &aggregates, &target.currency)?;
        opening_total = add_money(opening_total, amount).map_err(crate::error::internal)?;
        let (denomination_currency, quantity) = match target_denominations.get(&rule.target) {
            None => {
                missing_target_accounts.push(external_account(rule.target.clone())?);
                (String::new(), String::new())
            }
            Some(denomination) => {
                match quantity_value(rule, &quantities, denomination, &target.currency)? {
                    Some(quantity) => (denomination.clone(), money_text(quantity)),
                    None => (String::new(), String::new()),
                }
            }
        };
        let inputs = match rule.source() {
            Some(source) => balance_inputs(source, &direct, &quantities, &target.currency)?,
            None => Vec::new(),
        };
        lines.push(carry_forward_line(rule, target, amount, denomination_currency, quantity, inputs)?);
    }

    let left_behind_balances = left_behind_balances(&rules, &direct)
        .into_iter()
        .map(|(path, balance)| -> Result<_, Status> {
            Ok(LeftBehindBalance {
                source_account: external_account(path)?,
                currency: target.currency.clone(),
                balance: money_text(balance),
            })
        })
        .collect::<Result<Vec<_>, Status>>()?;
    let left_behind_quantities = left_behind_quantities(&rules, &quantities, &target_denominations)
        .into_iter()
        .map(|((path, denomination_currency), quantity)| -> Result<_, Status> {
            Ok(LeftBehindQuantity {
                source_account: external_account(path)?,
                denomination_currency,
                quantity: money_text(quantity),
            })
        })
        .collect::<Result<Vec<_>, Status>>()?;
    let accounts_used_twice = accounts_used_twice(&rules)
        .into_iter()
        .map(external_account)
        .collect::<Result<Vec<_>, Status>>()?;
    let status = match &predecessor {
        Some(source) if source.status != PeriodStatus::Closed => OpeningBalanceStatus::Provisional,
        _ => OpeningBalanceStatus::Final,
    };
    Ok(ListCarryForwardResponse {
        target_period_id: target.id,
        source_period_id: predecessor.as_ref().map_or(0, |source| source.id),
        source_profile_name: predecessor.map(|source| source.profile_name).unwrap_or_default(),
        currency: target.currency.clone(),
        status: status.into(),
        lines,
        opening_total: money_text(opening_total),
        left_behind_balances,
        left_behind_quantities,
        accounts_used_twice,
        missing_target_accounts,
    })
}

fn carry_forward_line(
    rule: &Rule,
    target: &PeriodContext,
    amount: IsoMoney,
    denomination_currency: String,
    quantity: String,
    inputs: Vec<CarryForwardInput>,
) -> Result<CarryForwardLine, Status> {
    let (kind, source_account, manual_amount, manual_quantity) = match &rule.value {
        Value::Balance { source } => (
            CarryForwardValueKind::Balance,
            external_account(source.clone())?,
            String::new(),
            String::new(),
        ),
        Value::Manual { amount, quantity } => (
            CarryForwardValueKind::Manual,
            String::new(),
            amount.normalize().to_string(),
            quantity.map(|quantity| quantity.normalize().to_string()).unwrap_or_default(),
        ),
    };
    Ok(CarryForwardLine {
        rule_id: rule.id,
        target_period_id: target.id,
        kind: kind.into(),
        source_account,
        manual_amount,
        manual_quantity,
        target_account: external_account(rule.target.clone())?,
        currency: target.currency.clone(),
        amount: money_text(amount),
        denomination_currency,
        quantity,
        inputs,
        created_at: rule.created_at.to_string(),
        created_by_user_id: rule.created_by_user_id.to_string(),
    })
}

fn requested_value(request: &SaveCarryForwardRuleRequest) -> Result<Value, Status> {
    match CarryForwardValueKind::try_from(request.kind) {
        Ok(CarryForwardValueKind::Balance) => {
            if !request.manual_amount.is_empty() || !request.manual_quantity.is_empty() {
                return Err(Status::invalid_argument("A balance value takes no manual amount or quantity"));
            }
            Ok(Value::Balance { source: parsed_segments(&request.source_account, "source account")? })
        }
        Ok(CarryForwardValueKind::Manual) => {
            if !request.source_account.is_empty() {
                return Err(Status::invalid_argument("A manual value takes no source account"));
            }
            let amount = parse_decimal_exact(&request.manual_amount)
                .map_err(|error| Status::invalid_argument(format!("manual amount: {error}")))?;
            let quantity = if request.manual_quantity.is_empty() {
                None
            } else {
                Some(parse_decimal_exact(&request.manual_quantity)
                    .map_err(|error| Status::invalid_argument(format!("manual quantity: {error}")))?)
            };
            Ok(Value::Manual { amount, quantity })
        }
        Ok(CarryForwardValueKind::Unspecified) | Err(_) => {
            Err(Status::invalid_argument("Choose a carry-forward value kind"))
        }
    }
}

/// Locks an open financial year whose rules are about to change.
async fn lock_year_for_change(
    tx: &mut Transaction<'_, Postgres>,
    period_id: i64,
) -> Result<PeriodContext, Status> {
    let target = load_period_context(tx, period_id).await?;
    super::super::lifecycle::lock_schema_periods_shared(tx, target.schema_id).await?;
    let target = load_period_context(tx, target.id).await?;
    super::super::lifecycle::ensure_profile_unapproved(tx, target.schema_id, "changed").await?;
    lock_carry_forward_rules(tx, target.id).await?;
    super::super::closing::ensure_openings_mutable(tx, target.id).await?;
    ensure_target_is_mutable(&target)?;
    Ok(target)
}

pub async fn save_carry_forward_rule(
    db_pool: &PgPool,
    request: SaveCarryForwardRuleRequest,
    created_by_user_id: Uuid,
) -> Result<CarryForwardLine, Status> {
    validate_period_id(request.target_period_id)?;
    crate::modules::accounting::require_enabled_anywhere(db_pool).await?;
    let value = requested_value(&request)?;
    let target_segments = parsed_segments(&request.target_account, "target account")?;
    let mut tx = db_pool.begin().await.map_err(internal_start)?;
    let target = lock_year_for_change(&mut tx, request.target_period_id).await?;
    let predecessor = predecessor_year(&mut tx, &target).await?.ok_or_else(|| {
        Status::failed_precondition(
            "Only a financial year that follows a year in another profile opens from carry-forward rules",
        )
    })?;
    let target_denomination = account_denomination_currency(&mut tx, &target, &target_segments).await?;
    let (kind, source, amount, quantity) = match value {
        Value::Balance { source } => {
            account_denomination_currency(&mut tx, &predecessor, &source).await?;
            (ValueKind::Balance, Some(source), None, None)
        }
        Value::Manual { amount, quantity } => {
            let foreign = target_denomination != target.currency;
            if quantity.is_some() != foreign {
                return Err(Status::invalid_argument(if foreign {
                    format!("Target account {} is kept in {target_denomination}; enter its quantity", request.target_account)
                } else {
                    format!("Target account {} is kept in {}; a quantity does not apply", request.target_account, target.currency)
                }));
            }
            (ValueKind::Manual, None, Some(amount), quantity)
        }
    };
    let rule_id = sqlx::query_scalar::<_, i64>(
        r#"INSERT INTO accounting_carry_forward_rules (
               schema_id, target_period_id, value_kind, source_account_segments,
               manual_amount, manual_quantity, target_account_segments, created_by_user_id
           ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
           RETURNING id"#,
    )
    .bind(target.schema_id)
    .bind(target.id)
    .bind(kind)
    .bind(source)
    .bind(amount)
    .bind(quantity)
    .bind(&target_segments)
    .bind(created_by_user_id)
    .fetch_one(&mut *tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to save carry-forward rule: {error}")))?;
    let report = carry_forward_report(&mut tx, &target).await?;
    tx.commit().await.map_err(internal_commit)?;
    report
        .lines
        .into_iter()
        .find(|line| line.rule_id == rule_id)
        .ok_or_else(|| crate::error::internal("Saved carry-forward rule is missing from its year"))
}

pub async fn delete_carry_forward_rule(
    db_pool: &PgPool,
    request: DeleteCarryForwardRuleRequest,
) -> Result<DeleteCarryForwardRuleResponse, Status> {
    validate_period_id(request.target_period_id)?;
    if request.rule_id <= 0 {
        return Err(Status::invalid_argument("rule_id must be positive"));
    }
    crate::modules::accounting::require_enabled_anywhere(db_pool).await?;
    let mut tx = db_pool.begin().await.map_err(internal_start)?;
    let target = lock_year_for_change(&mut tx, request.target_period_id).await?;
    let result = sqlx::query(
        "DELETE FROM accounting_carry_forward_rules WHERE id = $1 AND target_period_id = $2",
    )
    .bind(request.rule_id)
    .bind(target.id)
    .execute(&mut *tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to delete carry-forward rule: {error}")))?;
    tx.commit().await.map_err(internal_commit)?;
    Ok(DeleteCarryForwardRuleResponse { removed: result.rows_affected() == 1 })
}

pub async fn list_carry_forward(
    db_pool: &PgPool,
    request: ListCarryForwardRequest,
) -> Result<ListCarryForwardResponse, Status> {
    validate_period_id(request.target_period_id)?;
    crate::modules::accounting::require_enabled_anywhere(db_pool).await?;
    let mut tx = db_pool.begin().await.map_err(internal_start)?;
    let year_id = super::super::closing::opening_period_id(&mut tx, request.target_period_id).await?;
    let target = load_period_context(&mut tx, year_id).await?;
    let report = carry_forward_report(&mut tx, &target).await?;
    tx.commit().await.map_err(internal_commit)?;
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn eur(value: i64) -> IsoMoney {
        money_from_decimal(Decimal::from(value), "EUR").unwrap()
    }

    fn czk(value: i64) -> IsoMoney {
        money_from_decimal(Decimal::from(value), "CZK").unwrap()
    }

    fn path(segments: &[&str]) -> Vec<String> {
        segments.iter().map(|segment| (*segment).to_string()).collect()
    }

    fn rule(id: i64, value: Value, target: &[&str]) -> Rule {
        Rule {
            id,
            value,
            target: path(target),
            created_at: jiff::Timestamp::UNIX_EPOCH,
            created_by_user_id: Uuid::nil(),
        }
    }

    fn balance(source: &[&str]) -> Value {
        Value::Balance { source: path(source) }
    }

    fn manual(amount: i64) -> Value {
        Value::Manual { amount: Decimal::from(amount), quantity: None }
    }

    #[test]
    fn balance_values_include_subaccounts_and_may_share_a_target() {
        let aggregates = BTreeMap::from([
            (path(&["211"]), eur(1_000)),
            (path(&["395"]), eur(200)),
            (path(&["395", "01"]), eur(150)),
        ]);
        let rules = [
            rule(1, balance(&["211"]), &["211"]),
            rule(2, balance(&["395"]), &["378"]),
            rule(3, manual(-50), &["378"]),
        ];

        let openings = book_openings(&rules, &aggregates, "EUR").unwrap();

        assert_eq!(openings[&path(&["211"])], eur(1_000));
        assert_eq!(openings[&path(&["378"])], eur(150));
    }

    #[test]
    fn an_account_without_a_rule_opens_at_zero_and_is_reported_as_left_behind() {
        let direct = BTreeMap::from([
            (path(&["022"]), eur(300)),
            (path(&["211"]), eur(1_000)),
            (path(&["311"]), eur(0)),
        ]);
        let rules = [rule(1, balance(&["211"]), &["211"])];

        let openings = book_openings(&rules, &direct, "EUR").unwrap();

        assert!(!openings.contains_key(&path(&["022"])));
        assert_eq!(left_behind_balances(&rules, &direct), vec![(path(&["022"]), eur(300))]);
    }

    #[test]
    fn quantities_land_only_on_a_target_of_their_currency() {
        let quantities = BTreeMap::from([
            ((path(&["221", "01"]), "CZK".to_string()), czk(25_000)),
            ((path(&["221", "02"]), "USD".to_string()), money_from_decimal(Decimal::from(40), "USD").unwrap()),
        ]);
        let denominations = BTreeMap::from([(path(&["221"]), "CZK".to_string())]);
        let rules = [rule(1, balance(&["221"]), &["221"])];

        let openings = quantity_openings(&rules, &quantities, &denominations, "EUR").unwrap();

        assert_eq!(openings[&(path(&["221"]), "CZK".to_string())], czk(25_000));
        let left = left_behind_quantities(&rules, &quantities, &denominations);
        assert_eq!(left.len(), 1);
        assert_eq!(left[0].0, (path(&["221", "02"]), "USD".to_string()));
    }

    #[test]
    fn a_book_currency_target_carries_no_quantity() {
        let rules = [rule(1, balance(&["211"]), &["211"])];
        let denominations = BTreeMap::from([(path(&["211"]), "EUR".to_string())]);

        let openings = quantity_openings(&rules, &BTreeMap::new(), &denominations, "EUR").unwrap();

        assert!(openings.is_empty());
    }

    #[test]
    fn a_missing_target_is_named() {
        let rules = [rule(1, balance(&["211"]), &["299"])];

        let error = quantity_openings(&rules, &BTreeMap::new(), &BTreeMap::new(), "EUR").unwrap_err();

        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert!(error.message().contains("299"));
    }

    #[test]
    fn overlapping_sources_are_reported_as_used_twice() {
        let rules = [
            rule(1, balance(&["311"]), &["311"]),
            rule(2, balance(&["311", "01"]), &["315"]),
            rule(3, balance(&["211"]), &["211"]),
            rule(4, manual(10), &["211"]),
        ];

        assert_eq!(accounts_used_twice(&rules), BTreeSet::from([path(&["311", "01"])]));
    }
}
