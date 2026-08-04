//! Carry closing account balances from one accounting period into the next.
//!
//! Consecutive periods in one profile carry by identical account path until an
//! explicit mapping is configured. Periods in different profiles always use
//! explicit mappings. Preview and period closing share the same calculations
//! so a balance reported as uncovered cannot be silently omitted at close.

use common::proto::komp_ac::accounting::{
    ListOpeningBalanceAccountsRequest, ListOpeningBalanceAccountsResponse,
    MapOpeningBalanceAccountRequest, OpeningBalanceAccountMapping, OpeningBalanceStatus,
    UnmapOpeningBalanceAccountRequest, UnmapOpeningBalanceAccountResponse, UnmappedSourceBalance,
};
use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use rust_decimal::Decimal;
use sqlx::{PgPool, Postgres, Row, Transaction};
use std::collections::{BTreeMap, BTreeSet};
use tonic::Status;
use uuid::Uuid;

use super::account_tracking::ACCOUNTS_TABLE_NAME;
use super::relations::{AccountingRelations, resolve_accounting_relations_for_schema_id};
use crate::accounting::AccountPath;

#[derive(Clone)]
struct PeriodContext {
    id: i64,
    schema_id: i64,
    start: Date,
    end: Date,
    status: String,
    previous_period_id: Option<i64>,
    profile_name: String,
    currency: String,
}

enum OpeningCarry {
    None,
    SamePath,
    Mapped(Vec<(Vec<String>, Vec<String>)>),
}

type ClosedBalanceRow = (Vec<String>, String, Decimal);

pub async fn map_opening_balance_account(
    db_pool: &PgPool,
    request: MapOpeningBalanceAccountRequest,
    created_by_user_id: Uuid,
) -> Result<OpeningBalanceAccountMapping, Status> {
    validate_period_id(request.target_period_id)?;
    let source_segments = validated_segments(request.source_account_segments, "source account")?;
    let target_segments = validated_segments(request.target_account_segments, "target account")?;
    let mut tx = db_pool.begin().await.map_err(internal_start)?;
    lock_opening_balance_mappings(&mut tx, request.target_period_id).await?;
    let target = load_period_context(&mut tx, request.target_period_id).await?;
    ensure_target_is_mutable(&target)?;
    let source_period_id = target.previous_period_id.ok_or_else(|| {
        Status::failed_precondition("Target period has no configured previous period")
    })?;
    let source = load_period_context(&mut tx, source_period_id).await?;
    if source.currency != target.currency {
        return Err(Status::failed_precondition(format!(
            "Source profile currency {} does not match target profile currency {}",
            source.currency, target.currency
        )));
    }
    let source_denomination =
        account_denomination_currency(&mut tx, &source, &source_segments).await?;
    let target_denomination =
        account_denomination_currency(&mut tx, &target, &target_segments).await?;
    ensure_matching_denomination_currency(
        &source_segments,
        &source_denomination,
        &target_segments,
        &target_denomination,
    )?;

    let existing_target = sqlx::query_as::<_, (Vec<String>, Vec<String>)>(
        r#"SELECT source_account_segments, target_account_segments
           FROM accounting_period_account_mappings
           WHERE target_period_id = $1 AND target_account_segments = $2"#,
    )
    .bind(target.id)
    .bind(&target_segments)
    .fetch_optional(&mut *tx)
    .await
    .map_err(internal_mapping_read)?;
    if let Some((existing_source, _)) = existing_target {
        if existing_source != source_segments {
            return Err(Status::already_exists(
                "Target account is already linked to another source account",
            ));
        }
        tx.commit().await.map_err(internal_commit)?;
        return load_mapping(db_pool, target.id, &target_segments).await;
    }
    let existing_source = sqlx::query_scalar::<_, Vec<String>>(
        r#"SELECT target_account_segments
           FROM accounting_period_account_mappings
           WHERE target_period_id = $1 AND source_account_segments = $2"#,
    )
    .bind(target.id)
    .bind(&source_segments)
    .fetch_optional(&mut *tx)
    .await
    .map_err(internal_mapping_read)?;
    if existing_source.is_some() {
        return Err(Status::already_exists(
            "Source account is already linked to another target account",
        ));
    }
    let existing_mappings = sqlx::query_as::<_, (Vec<String>, Vec<String>)>(
        r#"SELECT source_account_segments, target_account_segments
           FROM accounting_period_account_mappings
           WHERE target_period_id = $1"#,
    )
    .bind(target.id)
    .fetch_all(&mut *tx)
    .await
    .map_err(internal_mapping_read)?;
    if existing_mappings
        .iter()
        .any(|(existing_source, _)| paths_overlap(existing_source, &source_segments))
    {
        return Err(Status::already_exists(
            "Source account overlaps an already linked parent or child account",
        ));
    }
    if existing_mappings
        .iter()
        .any(|(_, existing_target)| paths_overlap(existing_target, &target_segments))
    {
        return Err(Status::already_exists(
            "Target account overlaps an already linked parent or child account",
        ));
    }

    sqlx::query(
        r#"INSERT INTO accounting_period_account_mappings (
               target_period_id, source_account_segments, target_account_segments,
               created_by_user_id
           ) VALUES ($1, $2, $3, $4)"#,
    )
    .bind(target.id)
    .bind(&source_segments)
    .bind(&target_segments)
    .bind(created_by_user_id)
    .execute(&mut *tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to create account mapping: {error}")))?;
    tx.commit().await.map_err(internal_commit)?;
    load_mapping(db_pool, target.id, &target_segments).await
}

pub async fn unmap_opening_balance_account(
    db_pool: &PgPool,
    request: UnmapOpeningBalanceAccountRequest,
) -> Result<UnmapOpeningBalanceAccountResponse, Status> {
    validate_period_id(request.target_period_id)?;
    let target_segments = validated_segments(request.target_account_segments, "target account")?;
    let mut tx = db_pool.begin().await.map_err(internal_start)?;
    lock_opening_balance_mappings(&mut tx, request.target_period_id).await?;
    let target = load_period_context(&mut tx, request.target_period_id).await?;
    ensure_target_is_mutable(&target)?;
    let result = sqlx::query(
        r#"DELETE FROM accounting_period_account_mappings
           WHERE target_period_id = $1 AND target_account_segments = $2"#,
    )
    .bind(target.id)
    .bind(&target_segments)
    .execute(&mut *tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to remove account mapping: {error}")))?;
    tx.commit().await.map_err(internal_commit)?;
    Ok(UnmapOpeningBalanceAccountResponse {
        removed: result.rows_affected() == 1,
    })
}

pub async fn list_opening_balance_accounts(
    db_pool: &PgPool,
    request: ListOpeningBalanceAccountsRequest,
) -> Result<ListOpeningBalanceAccountsResponse, Status> {
    validate_period_id(request.target_period_id)?;
    let mut tx = db_pool.begin().await.map_err(internal_start)?;
    let target = load_period_context(&mut tx, request.target_period_id).await?;
    let rows = sqlx::query_scalar::<_, Vec<String>>(
        r#"SELECT target_account_segments
           FROM accounting_period_account_mappings
           WHERE target_period_id = $1
           ORDER BY target_account_segments"#,
    )
    .bind(target.id)
    .fetch_all(&mut *tx)
    .await
    .map_err(internal_mapping_read)?;
    let unmapped_source_balances = load_unmapped_source_balances(&mut tx, &target).await?;
    tx.commit().await.map_err(internal_commit)?;

    let mut mappings = Vec::with_capacity(rows.len());
    for target_segments in rows {
        mappings.push(load_mapping(db_pool, target.id, &target_segments).await?);
    }
    Ok(ListOpeningBalanceAccountsResponse {
        mappings,
        unmapped_source_balances,
    })
}

/// Predecessor accounts whose balance no mapping carries forward.
///
/// Only meaningful once the target period carries balances by explicit mapping.
/// While it still inherits by account path every predecessor balance arrives on
/// its own, so nothing can be left behind and the list is empty.
async fn load_unmapped_source_balances(
    tx: &mut Transaction<'_, Postgres>,
    target: &PeriodContext,
) -> Result<Vec<UnmappedSourceBalance>, Status> {
    let Some(source_period_id) = target.previous_period_id else {
        return Ok(Vec::new());
    };
    let source = load_period_context(tx, source_period_id).await?;
    if !uses_explicit_mappings(tx, target.id, target.schema_id, source.schema_id).await? {
        return Ok(Vec::new());
    }
    let mapped_sources = sqlx::query_scalar::<_, Vec<String>>(
        r#"SELECT source_account_segments
           FROM accounting_period_account_mappings
           WHERE target_period_id = $1"#,
    )
    .bind(target.id)
    .fetch_all(&mut **tx)
    .await
    .map_err(internal_mapping_read)?;

    let aggregate_balances = account_aggregate_balances(tx, source.clone()).await?;
    let aggregates_by_currency = BTreeMap::from([(source.currency.clone(), aggregate_balances)]);
    let uncovered_balances = uncovered_direct_balances(&aggregates_by_currency, &mapped_sources)?;
    let mut unmapped = Vec::new();
    for (segments, currency, balance) in uncovered_balances {
        unmapped.push(UnmappedSourceBalance {
            source_period_id: source.id,
            source_profile_name: source.profile_name.clone(),
            source_account_segments: segments,
            currency,
            unmapped_balance: decimal_text(balance),
            status: if source.status == "closed" {
                OpeningBalanceStatus::Final.into()
            } else {
                OpeningBalanceStatus::Provisional.into()
            },
        });
    }
    Ok(unmapped)
}

/// Aggregate closing balance for every account path, including descendants.
///
/// Open periods are calculated with one grouped activity query per period and
/// rolled up in Rust. This avoids recursively querying once per account path.
async fn account_aggregate_balances(
    tx: &mut Transaction<'_, Postgres>,
    period: PeriodContext,
) -> Result<BTreeMap<Vec<String>, Decimal>, Status> {
    let mut cursor = period;
    let mut open_periods = Vec::new();
    let mut visited = BTreeSet::new();
    let mut aggregate_balances = BTreeMap::new();

    loop {
        if !visited.insert(cursor.id) {
            return Err(Status::internal(format!(
                "Accounting period chain contains a cycle at period {}",
                cursor.id
            )));
        }
        if cursor.status == "closed" {
            aggregate_balances = load_closed_aggregate_balances(tx, &cursor).await?;
            break;
        }

        let Some(previous_period_id) = cursor.previous_period_id else {
            open_periods.push((cursor, OpeningCarry::None));
            break;
        };
        let previous = load_period_context(tx, previous_period_id).await?;
        let by_mapping =
            uses_explicit_mappings(tx, cursor.id, cursor.schema_id, previous.schema_id).await?;
        if by_mapping {
            let mappings = load_account_mappings(tx, cursor.id).await?;
            let has_mappings = !mappings.is_empty();
            open_periods.push((cursor, OpeningCarry::Mapped(mappings)));
            if !has_mappings {
                break;
            }
        } else {
            open_periods.push((cursor, OpeningCarry::SamePath));
        }
        cursor = previous;
    }

    for (period, carry) in open_periods.into_iter().rev() {
        aggregate_balances = calculate_open_period_balances(
            tx,
            &period,
            carry,
            &aggregate_balances,
        )
        .await?;
    }
    Ok(aggregate_balances)
}

async fn load_closed_aggregate_balances(
    tx: &mut Transaction<'_, Postgres>,
    period: &PeriodContext,
) -> Result<BTreeMap<Vec<String>, Decimal>, Status> {
    Ok(load_closed_balance_rows(tx, period)
        .await?
        .into_iter()
        .map(|(segments, _, balance)| (segments, balance))
        .collect())
}

async fn load_closed_balance_rows(
    tx: &mut Transaction<'_, Postgres>,
    period: &PeriodContext,
) -> Result<Vec<ClosedBalanceRow>, Status> {
    let rows = sqlx::query_as::<_, ClosedBalanceRow>(
        r#"SELECT account_segments, currency, closing_balance
           FROM accounting_period_balances
           WHERE period_id = $1
           ORDER BY currency, account_segments"#,
    )
    .bind(period.id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to load source account balances: {error}")))?;
    ensure_closed_balance_currency(period.id, &period.currency, &rows)?;
    Ok(rows)
}

fn ensure_closed_balance_currency(
    period_id: i64,
    expected_currency: &str,
    rows: &[ClosedBalanceRow],
) -> Result<(), Status> {
    if let Some((segments, stored_currency, _)) = rows
        .iter()
        .find(|(_, stored_currency, _)| stored_currency != expected_currency)
    {
        return Err(Status::data_loss(format!(
            "Accounting period {period_id} contains balance {:?} in {stored_currency}, but its profile book currency is {expected_currency}",
            segments
        )));
    }
    Ok(())
}

async fn load_account_mappings(
    tx: &mut Transaction<'_, Postgres>,
    target_period_id: i64,
) -> Result<Vec<(Vec<String>, Vec<String>)>, Status> {
    sqlx::query_as(
        r#"SELECT source_account_segments, target_account_segments
           FROM accounting_period_account_mappings
           WHERE target_period_id = $1"#,
    )
    .bind(target_period_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(internal_mapping_read)
}

async fn calculate_open_period_balances(
    tx: &mut Transaction<'_, Postgres>,
    period: &PeriodContext,
    carry: OpeningCarry,
    previous_aggregates: &BTreeMap<Vec<String>, Decimal>,
) -> Result<BTreeMap<Vec<String>, Decimal>, Status> {
    let relations = resolve_accounting_relations_for_schema_id(tx, period.schema_id).await?;
    let accounts = super::account_tracking::resolve_account_tracking_relation(
        &mut **tx,
        &period.profile_name,
    )
    .await?;
    let account_paths = super::account_tracking::load_account_paths(&mut **tx, &accounts).await?;
    let mut direct_balances = account_paths
        .values()
        .cloned()
        .map(|segments| (segments, Decimal::ZERO))
        .collect::<BTreeMap<_, _>>();

    let rows = sqlx::query_as::<_, (i64, Decimal)>(sqlx::AssertSqlSafe(format!(
        r#"SELECT line.account_id,
                  COALESCE(SUM(line.amount) FILTER (WHERE line.side = 'debit'), 0)
                  - COALESCE(SUM(line.amount) FILTER (WHERE line.side = 'credit'), 0)
           FROM {} line
           JOIN {} journal ON journal.id = line.journal_entry_id
           WHERE journal.accounting_date BETWEEN $1 AND $2
             AND journal.closed_at IS NOT NULL
             AND line.deleted = FALSE
           GROUP BY line.account_id"#,
        relations.journal_lines(),
        relations.general_ledger(),
    )))
    .bind(period.start.to_sqlx())
    .bind(period.end.to_sqlx())
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| {
        Status::internal(format!("Failed to aggregate source period activity: {error}"))
    })?;
    for (account_id, balance) in rows {
        let segments = account_paths.get(&account_id).ok_or_else(|| {
            Status::internal(format!(
                "Account {account_id} from source period activity is missing from the account hierarchy"
            ))
        })?;
        add_decimal_balance(&mut direct_balances, segments, balance)?;
    }

    match carry {
        OpeningCarry::None => {}
        OpeningCarry::SamePath => {
            for (segments, opening) in direct_account_balances(previous_aggregates)? {
                add_decimal_balance(&mut direct_balances, &segments, opening)?;
            }
        }
        OpeningCarry::Mapped(mappings) => {
            for (source_segments, target_segments) in mappings {
                let opening = previous_aggregates
                    .get(&source_segments)
                    .copied()
                    .unwrap_or(Decimal::ZERO);
                add_decimal_balance(&mut direct_balances, &target_segments, opening)?;
            }
        }
    }

    roll_up_direct_balances(&direct_balances)
}

/// Removes immediate-child aggregates so a parent reports only value posted
/// directly to that parent. This prevents both double reporting and omission
/// when an account received postings before subaccounts were added beneath it.
fn direct_account_balances(
    aggregate_balances: &BTreeMap<Vec<String>, Decimal>,
) -> Result<BTreeMap<Vec<String>, Decimal>, Status> {
    let mut direct_balances = aggregate_balances.clone();
    for (child_segments, child_balance) in aggregate_balances {
        if child_segments.len() < 2 {
            continue;
        }
        let parent_segments = &child_segments[..child_segments.len() - 1];
        let parent_balance = direct_balances.get_mut(parent_segments).ok_or_else(|| {
            Status::internal(format!(
                "Aggregate account balance {:?} is missing its parent {:?}",
                child_segments, parent_segments
            ))
        })?;
        *parent_balance = parent_balance.checked_sub(*child_balance).ok_or_else(|| {
            Status::internal(format!(
                "Account balance overflow while separating direct balance for {:?}",
                parent_segments
            ))
        })?;
    }
    Ok(direct_balances)
}

fn uncovered_direct_balances(
    aggregates_by_currency: &BTreeMap<String, BTreeMap<Vec<String>, Decimal>>,
    mapped_sources: &[Vec<String>],
) -> Result<Vec<(Vec<String>, String, Decimal)>, Status> {
    let mut uncovered = Vec::new();
    for (currency, aggregate_balances) in aggregates_by_currency {
        for (segments, balance) in direct_account_balances(aggregate_balances)? {
            if balance.is_zero()
                || mapped_sources
                    .iter()
                    .any(|mapped_source| segments.starts_with(mapped_source))
            {
                continue;
            }
            uncovered.push((segments, currency.clone(), balance));
        }
    }
    Ok(uncovered)
}

fn add_decimal_balance(
    balances: &mut BTreeMap<Vec<String>, Decimal>,
    segments: &[String],
    amount: Decimal,
) -> Result<(), Status> {
    let balance = balances.get_mut(segments).ok_or_else(|| {
        Status::internal(format!("Account {:?} is missing from the account hierarchy", segments))
    })?;
    *balance = balance.checked_add(amount).ok_or_else(|| {
        Status::internal(format!("Account balance overflow for {:?}", segments))
    })?;
    Ok(())
}

fn roll_up_direct_balances(
    direct_balances: &BTreeMap<Vec<String>, Decimal>,
) -> Result<BTreeMap<Vec<String>, Decimal>, Status> {
    let mut aggregate_balances = direct_balances
        .keys()
        .cloned()
        .map(|segments| (segments, Decimal::ZERO))
        .collect::<BTreeMap<_, _>>();
    for (segments, balance) in direct_balances {
        for depth in 1..=segments.len() {
            add_decimal_balance(&mut aggregate_balances, &segments[..depth], *balance)?;
        }
    }
    Ok(aggregate_balances)
}

async fn load_mapping(
    db_pool: &PgPool,
    target_period_id: i64,
    target_segments: &[String],
) -> Result<OpeningBalanceAccountMapping, Status> {
    let mut tx = db_pool.begin().await.map_err(internal_start)?;
    let target = load_period_context(&mut tx, target_period_id).await?;
    let source_period_id = target.previous_period_id.ok_or_else(|| {
        Status::failed_precondition("Target period has no configured previous period")
    })?;
    let source = load_period_context(&mut tx, source_period_id).await?;
    let row = sqlx::query(
        r#"SELECT source_account_segments, target_account_segments,
                  created_at, created_by_user_id
           FROM accounting_period_account_mappings
           WHERE target_period_id = $1 AND target_account_segments = $2"#,
    )
    .bind(target.id)
    .bind(target_segments)
    .fetch_optional(&mut *tx)
    .await
    .map_err(internal_mapping_read)?
    .ok_or_else(|| Status::not_found("Opening balance account mapping was not found"))?;
    let source_segments: Vec<String> = row.try_get("source_account_segments").map_err(row_error)?;
    let stored_target_segments: Vec<String> =
        row.try_get("target_account_segments").map_err(row_error)?;
    let source_denomination =
        account_denomination_currency(&mut tx, &source, &source_segments).await?;
    let target_denomination =
        account_denomination_currency(&mut tx, &target, &stored_target_segments).await?;
    ensure_matching_denomination_currency(
        &source_segments,
        &source_denomination,
        &stored_target_segments,
        &target_denomination,
    )?;
    let (opening_balance, source_is_final) =
        ending_balance(&mut tx, source.clone(), source_segments.clone()).await?;
    let (period_debit, period_credit) =
        period_activity(&mut tx, &target, &stored_target_segments, false).await?;
    let created_at = row
        .try_get::<jiff_sqlx::Timestamp, _>("created_at")
        .map_err(row_error)?
        .to_jiff()
        .to_string();
    let created_by_user_id: Uuid = row.try_get("created_by_user_id").map_err(row_error)?;
    tx.commit().await.map_err(internal_commit)?;
    Ok(OpeningBalanceAccountMapping {
        target_period_id: target.id,
        source_period_id: source.id,
        source_profile_name: source.profile_name,
        source_account_segments: source_segments,
        target_profile_name: target.profile_name,
        target_account_segments: stored_target_segments,
        currency: target.currency,
        opening_balance: decimal_text(opening_balance),
        period_debit: decimal_text(period_debit),
        period_credit: decimal_text(period_credit),
        current_balance: decimal_text(opening_balance + period_debit - period_credit),
        status: if source_is_final {
            OpeningBalanceStatus::Final.into()
        } else {
            OpeningBalanceStatus::Provisional.into()
        },
        created_at,
        created_by_user_id: created_by_user_id.to_string(),
    })
}

async fn ending_balance(
    tx: &mut Transaction<'_, Postgres>,
    period: PeriodContext,
    account_segments: Vec<String>,
) -> Result<(Decimal, bool), Status> {
    let source_is_final = period.status == "closed";
    let mut cursor = period;
    let mut segments = account_segments;
    let mut open_periods = Vec::new();
    let mut visited = BTreeSet::new();
    let mut balance = Decimal::ZERO;

    loop {
        if !visited.insert(cursor.id) {
            return Err(Status::internal(format!(
                "Accounting period chain contains a cycle at period {}",
                cursor.id
            )));
        }
        if cursor.status == "closed" {
            balance = load_closed_balance_rows(tx, &cursor)
                .await?
                .into_iter()
                .find(|(stored_segments, _, _)| stored_segments == &segments)
                .map(|(_, _, balance)| balance)
                .unwrap_or(Decimal::ZERO);
            break;
        }

        open_periods.push((cursor.clone(), segments.clone()));
        let Some(previous_period_id) = cursor.previous_period_id else {
            break;
        };
        let previous = load_period_context(tx, previous_period_id).await?;
        let by_mapping =
            uses_explicit_mappings(tx, cursor.id, cursor.schema_id, previous.schema_id).await?;
        let previous_segments = if by_mapping {
            sqlx::query_scalar::<_, Vec<String>>(
                r#"SELECT source_account_segments
                   FROM accounting_period_account_mappings
                   WHERE target_period_id = $1 AND target_account_segments = $2"#,
            )
            .bind(cursor.id)
            .bind(&segments)
            .fetch_optional(&mut **tx)
            .await
            .map_err(internal_mapping_read)?
        } else {
            Some(segments.clone())
        };
        let Some(previous_segments) = previous_segments else {
            break;
        };
        cursor = previous;
        segments = previous_segments;
    }

    for (period, segments) in open_periods.into_iter().rev() {
        ensure_account_exists(tx, &period, &segments).await?;
        let (debit, credit) = period_activity(tx, &period, &segments, true).await?;
        balance = balance + debit - credit;
    }
    Ok((balance, source_is_final))
}

/// Produces the complete opening-balance rows that a closing period snapshot
/// must receive from its predecessor. Explicit transfers are rejected while
/// any nonzero predecessor balance remains uncovered.
pub(super) async fn closing_opening_balances(
    tx: &mut Transaction<'_, Postgres>,
    target_period_id: i64,
    target_schema_id: i64,
    previous_period_id: i64,
    known_target_paths: &BTreeSet<Vec<String>>,
) -> Result<Vec<(Vec<String>, String, Decimal)>, Status> {
    let target = load_period_context(tx, target_period_id).await?;
    if target.schema_id != target_schema_id {
        return Err(Status::internal(format!(
            "Target period {target_period_id} changed profile while carrying balances forward"
        )));
    }
    let previous = load_period_context(tx, previous_period_id).await?;
    if previous.currency != target.currency {
        return Err(Status::failed_precondition(format!(
            "Source profile currency {} does not match target profile currency {}",
            previous.currency, target.currency
        )));
    }
    let by_mapping = uses_explicit_mappings(
        tx,
        target_period_id,
        target_schema_id,
        previous.schema_id,
    )
    .await?;
    let previous_rows = load_closed_balance_rows(tx, &previous).await?;
    if !by_mapping {
        return Ok(previous_rows);
    }

    let mappings = load_account_mappings(tx, target_period_id).await?;
    let mapped_sources = mappings
        .iter()
        .map(|(source_segments, _)| source_segments.clone())
        .collect::<Vec<_>>();
    let mut aggregates_by_currency = BTreeMap::new();
    let mut previous_balances = BTreeMap::new();
    for (segments, currency, balance) in previous_rows {
        aggregates_by_currency
            .entry(currency.clone())
            .or_insert_with(BTreeMap::new)
            .insert(segments.clone(), balance);
        previous_balances.insert((segments, currency), balance);
    }
    let uncovered = uncovered_direct_balances(&aggregates_by_currency, &mapped_sources)?;
    if let Some((segments, currency, balance)) = uncovered.first() {
        return Err(Status::failed_precondition(format!(
            "Period {target_period_id} cannot close because predecessor period \
             {previous_period_id} has {} unmapped nonzero balance(s); first uncovered balance is \
             {:?} {} {}. List opening-balance accounts and map or close out every uncovered balance",
            uncovered.len(),
            segments,
            balance.normalize(),
            currency,
        )));
    }

    let mut carried = BTreeMap::<(Vec<String>, String), Decimal>::new();
    for (source_segments, target_segments) in mappings {
        if !known_target_paths.contains(&target_segments) {
            return Err(Status::failed_precondition(format!(
                "Mapped target account {:?} no longer exists",
                target_segments
            )));
        }
        let source_denomination =
            account_denomination_currency(tx, &previous, &source_segments).await?;
        let target_denomination =
            account_denomination_currency(tx, &target, &target_segments).await?;
        ensure_matching_denomination_currency(
            &source_segments,
            &source_denomination,
            &target_segments,
            &target_denomination,
        )?;
        for ((segments, currency), balance) in &previous_balances {
            if segments != &source_segments {
                continue;
            }
            for depth in 1..=target_segments.len() {
                let target_path = target_segments[..depth].to_vec();
                if !known_target_paths.contains(&target_path) {
                    return Err(Status::internal(format!(
                        "Mapped target account {:?} is missing ancestor {:?}",
                        target_segments, target_path
                    )));
                }
                let current = carried
                    .entry((target_path, currency.clone()))
                    .or_insert(Decimal::ZERO);
                *current = current.checked_add(*balance).ok_or_else(|| {
                    Status::internal(format!(
                        "Opening balance overflow while carrying {:?}",
                        source_segments
                    ))
                })?;
            }
        }
    }
    Ok(carried
        .into_iter()
        .map(|((segments, currency), balance)| (segments, currency, balance))
        .collect())
}

/// Whether a period takes its opening balances from explicit mappings rather
/// than inheriting them by account path.
///
/// A predecessor in another profile leaves no choice, since the two profiles
/// have unrelated account trees. Within one profile the period inherits by path
/// until the first mapping is recorded, and from then on carries only what is
/// mapped. The period close and every live balance preview must agree on this,
/// so both read it from here.
async fn uses_explicit_mappings(
    tx: &mut Transaction<'_, Postgres>,
    target_period_id: i64,
    target_schema_id: i64,
    source_schema_id: i64,
) -> Result<bool, Status> {
    if source_schema_id != target_schema_id {
        return Ok(true);
    }
    has_opening_balance_mappings(tx, target_period_id).await
}

async fn has_opening_balance_mappings(
    tx: &mut Transaction<'_, Postgres>,
    target_period_id: i64,
) -> Result<bool, Status> {
    sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS (
               SELECT 1
               FROM accounting_period_account_mappings
               WHERE target_period_id = $1
           )"#,
    )
    .bind(target_period_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(internal_mapping_read)
}

async fn period_activity(
    tx: &mut Transaction<'_, Postgres>,
    period: &PeriodContext,
    account_segments: &[String],
    closed_only: bool,
) -> Result<(Decimal, Decimal), Status> {
    let relations = resolve_accounting_relations_for_schema_id(tx, period.schema_id).await?;
    let account_id = account_id_for_path(tx, &relations, account_segments).await?;
    let accounts = accounts_table(&period.profile_name);
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"WITH RECURSIVE descendants AS (
               SELECT id FROM {accounts} WHERE id = $1 AND deleted = FALSE
               UNION ALL
               SELECT child.id
               FROM {accounts} child
               JOIN descendants parent ON child.parent_account_id = parent.id
               WHERE child.deleted = FALSE
           )
           SELECT COALESCE(SUM(line.amount) FILTER (WHERE line.side = 'debit'), 0) AS debit,
                  COALESCE(SUM(line.amount) FILTER (WHERE line.side = 'credit'), 0) AS credit
           FROM {lines} line
           JOIN {ledger} journal ON journal.id = line.journal_entry_id
           WHERE line.account_id IN (SELECT id FROM descendants)
             AND line.deleted = FALSE
             AND journal.accounting_date BETWEEN $2 AND $3
             AND (NOT $4 OR journal.closed_at IS NOT NULL)"#,
        accounts = accounts,
        lines = relations.journal_lines(),
        ledger = relations.general_ledger(),
    )))
    .bind(account_id)
    .bind(period.start.to_sqlx())
    .bind(period.end.to_sqlx())
    .bind(closed_only)
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to calculate account activity: {error}")))?;
    Ok((
        row.try_get("debit").map_err(row_error)?,
        row.try_get("credit").map_err(row_error)?,
    ))
}

async fn ensure_account_exists(
    tx: &mut Transaction<'_, Postgres>,
    period: &PeriodContext,
    segments: &[String],
) -> Result<(), Status> {
    let relations = resolve_accounting_relations_for_schema_id(tx, period.schema_id).await?;
    account_id_for_path(tx, &relations, segments)
        .await
        .map(|_| ())
}

async fn account_denomination_currency(
    tx: &mut Transaction<'_, Postgres>,
    period: &PeriodContext,
    segments: &[String],
) -> Result<String, Status> {
    let relations = resolve_accounting_relations_for_schema_id(tx, period.schema_id).await?;
    let table = accounts_table(relations.profile_name());
    sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(format!(
        r#"WITH RECURSIVE paths AS (
               SELECT id, ARRAY[segment] AS segments, denomination_currency
               FROM {table}
               WHERE parent_account_id IS NULL AND deleted = FALSE
               UNION ALL
               SELECT child.id, parent.segments || child.segment,
                      child.denomination_currency
               FROM {table} child
               JOIN paths parent ON child.parent_account_id = parent.id
               WHERE child.deleted = FALSE
           )
           SELECT denomination_currency FROM paths WHERE segments = $1"#,
    )))
    .bind(segments)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to locate account currency: {error}")))?
    .ok_or_else(|| {
        Status::not_found(format!(
            "Account {:?} was not found in profile '{}'",
            segments,
            relations.profile_name()
        ))
    })
}

fn ensure_matching_denomination_currency(
    source_segments: &[String],
    source_currency: &str,
    target_segments: &[String],
    target_currency: &str,
) -> Result<(), Status> {
    if source_currency == target_currency {
        return Ok(());
    }
    Err(Status::failed_precondition(format!(
        "Source account {:?} is denominated in {}, but target account {:?} is denominated in {}; explicit carry-forward mappings require matching denomination currencies",
        source_segments, source_currency, target_segments, target_currency
    )))
}

async fn account_id_for_path(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
    segments: &[String],
) -> Result<i64, Status> {
    let table = accounts_table(relations.profile_name());
    sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        r#"WITH RECURSIVE paths AS (
               SELECT id, ARRAY[segment] AS segments
               FROM {table}
               WHERE parent_account_id IS NULL AND deleted = FALSE
               UNION ALL
               SELECT child.id, parent.segments || child.segment
               FROM {table} child
               JOIN paths parent ON child.parent_account_id = parent.id
               WHERE child.deleted = FALSE
           )
           SELECT id FROM paths WHERE segments = $1"#,
    )))
    .bind(segments)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to locate account: {error}")))?
    .ok_or_else(|| {
        Status::not_found(format!(
            "Account {:?} was not found in profile '{}'",
            segments,
            relations.profile_name()
        ))
    })
}

async fn load_period_context(
    tx: &mut Transaction<'_, Postgres>,
    period_id: i64,
) -> Result<PeriodContext, Status> {
    let row = sqlx::query(
        r#"SELECT period.id, period.schema_id, period.period_start, period.period_end,
                  period.status, period.previous_period_id, schema_meta.name AS profile_name,
                  schema_meta.accounting_currency
           FROM accounting_periods period
           JOIN schemas schema_meta ON schema_meta.id = period.schema_id
           WHERE period.id = $1"#,
    )
    .bind(period_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to load accounting period: {error}")))?
    .ok_or_else(|| Status::not_found(format!("Period {period_id} was not found")))?;
    let currency = row
        .try_get::<Option<String>, _>("accounting_currency")
        .map_err(row_error)?
        .ok_or_else(|| Status::failed_precondition("Profile accounting currency is missing"))?;
    Ok(PeriodContext {
        id: row.try_get("id").map_err(row_error)?,
        schema_id: row.try_get("schema_id").map_err(row_error)?,
        start: row
            .try_get::<jiff_sqlx::Date, _>("period_start")
            .map_err(row_error)?
            .to_jiff(),
        end: row
            .try_get::<jiff_sqlx::Date, _>("period_end")
            .map_err(row_error)?
            .to_jiff(),
        status: row.try_get("status").map_err(row_error)?,
        previous_period_id: row.try_get("previous_period_id").map_err(row_error)?,
        profile_name: row.try_get("profile_name").map_err(row_error)?,
        currency,
    })
}

fn ensure_target_is_mutable(target: &PeriodContext) -> Result<(), Status> {
    if target.status == "open" {
        Ok(())
    } else {
        Err(Status::failed_precondition(format!(
            "Target period {} must be open to change account mappings",
            target.id
        )))
    }
}

pub(super) async fn lock_opening_balance_mappings(
    tx: &mut Transaction<'_, Postgres>,
    target_period_id: i64,
) -> Result<(), Status> {
    let lock_name = format!("opening-balance-mappings:{target_period_id}");
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(lock_name)
        .execute(&mut **tx)
        .await
        .map_err(|error| Status::internal(format!("Failed to lock account mappings: {error}")))?;
    Ok(())
}

fn validated_segments(segments: Vec<String>, field: &str) -> Result<Vec<String>, Status> {
    AccountPath::from_segments(segments)
        .map(|path| path.segments().to_vec())
        .map_err(|error| Status::invalid_argument(format!("Invalid {field}: {error}")))
}

fn paths_overlap(left: &[String], right: &[String]) -> bool {
    left.starts_with(right) || right.starts_with(left)
}

fn validate_period_id(period_id: i64) -> Result<(), Status> {
    if period_id > 0 {
        Ok(())
    } else {
        Err(Status::invalid_argument(
            "target_period_id must be positive",
        ))
    }
}

fn accounts_table(profile_name: &str) -> String {
    format!(
        "{}.{}",
        quote_identifier(profile_name),
        quote_identifier(ACCOUNTS_TABLE_NAME)
    )
}

fn quote_identifier(identifier: &str) -> String {
    format!(r#""{}""#, identifier.replace('"', "\"\""))
}

fn decimal_text(value: Decimal) -> String {
    value.normalize().to_string()
}

fn row_error(error: sqlx::Error) -> Status {
    Status::internal(format!("Failed to read opening balance data: {error}"))
}

fn internal_start(error: sqlx::Error) -> Status {
    Status::internal(format!(
        "Failed to start opening balance transaction: {error}"
    ))
}

fn internal_commit(error: sqlx::Error) -> Status {
    Status::internal(format!(
        "Failed to commit opening balance transaction: {error}"
    ))
}

fn internal_mapping_read(error: sqlx::Error) -> Status {
    Status::internal(format!("Failed to read account mappings: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn path(segments: &[&str]) -> Vec<String> {
        segments.iter().map(|segment| (*segment).to_string()).collect()
    }

    #[test]
    fn direct_balances_separate_parent_from_child() {
        let aggregates = BTreeMap::from([
            (path(&["311"]), Decimal::new(13_000, 0)),
            (path(&["311", "10"]), Decimal::new(10_000, 0)),
        ]);

        let direct = direct_account_balances(&aggregates).unwrap();

        assert_eq!(direct[&path(&["311"])], Decimal::new(3_000, 0));
        assert_eq!(direct[&path(&["311", "10"])], Decimal::new(10_000, 0));
    }

    #[test]
    fn direct_balances_separate_three_hierarchy_levels() {
        let aggregates = BTreeMap::from([
            (path(&["311"]), Decimal::new(12_000, 0)),
            (path(&["311", "10"]), Decimal::new(7_000, 0)),
            (path(&["311", "10", "01"]), Decimal::new(2_000, 0)),
        ]);

        let direct = direct_account_balances(&aggregates).unwrap();

        assert_eq!(direct[&path(&["311"])], Decimal::new(5_000, 0));
        assert_eq!(direct[&path(&["311", "10"])], Decimal::new(5_000, 0));
        assert_eq!(direct[&path(&["311", "10", "01"])], Decimal::new(2_000, 0));
    }

    #[test]
    fn direct_balances_reject_a_child_without_its_parent() {
        let aggregates = BTreeMap::from([(
            path(&["311", "10"]),
            Decimal::new(10_000, 0),
        )]);

        let error = direct_account_balances(&aggregates).unwrap_err();

        assert_eq!(error.code(), tonic::Code::Internal);
        assert!(error.message().contains("missing its parent"));
    }

    #[test]
    fn closed_balances_reject_currency_outside_the_profiles_book_currency() {
        let rows = vec![
            (path(&["311"]), "EUR".to_string(), Decimal::ONE),
            (path(&["321"]), "USD".to_string(), Decimal::ONE),
        ];

        let error = ensure_closed_balance_currency(42, "EUR", &rows).unwrap_err();

        assert_eq!(error.code(), tonic::Code::DataLoss);
        assert!(error.message().contains("period 42"));
        assert!(error.message().contains("USD"));
        assert!(error.message().contains("EUR"));
    }

    #[test]
    fn explicit_mappings_require_matching_denomination_currencies() {
        for (source, target, allowed) in [
            ("EUR", "EUR", true),
            ("CZK", "CZK", true),
            ("EUR", "CZK", false),
            ("CZK", "EUR", false),
        ] {
            let result = ensure_matching_denomination_currency(
                &path(&["source"]),
                source,
                &path(&["target"]),
                target,
            );
            if allowed {
                result.expect("matching denomination currencies must be accepted");
            } else {
                let error = result.expect_err("different denomination currencies must be rejected");
                assert_eq!(error.code(), tonic::Code::FailedPrecondition);
            }
        }
    }
}
