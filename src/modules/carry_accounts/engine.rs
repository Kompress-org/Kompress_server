use super::{
    Mode,
    calculation::{self, AccountBalance, RootBalance, Side},
    settings::{self, Settings},
};
use crate::column_types::money::{IsoMoney, money_from_decimal, money_to_proto, round_money};
use crate::modules::accounting::{
    accounts::tracking::{
        load_account_numbers, record_journal_lines, resolve_account_tracking_relation,
    },
    periods::{
        self,
        balance_carry_forward::{PeriodContext, load_period_context},
        lifecycle,
    },
    relations::resolve_accounting_relations_for_schema_id,
};
use common::proto::komp_ac::accounting::*;
use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, Postgres, Row, Transaction};
use std::collections::BTreeMap;
use tonic::Status;
use uuid::Uuid;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Line {
    account: i64,
    #[serde(with = "common::iso_money::serde")]
    amount: IsoMoney,
    #[serde(with = "common::iso_money::serde")]
    quantity: IsoMoney,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct JournalSpec {
    schema: i64,
    date: String,
    description: String,
    lines: Vec<Line>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
struct ForeignQuantity(#[serde(with = "common::iso_money::serde")] IsoMoney);
#[derive(Clone, Debug, Serialize, Deserialize)]
struct Evidence {
    balance: RootBalance,
    #[serde(with = "common::iso_money::serde")]
    visible_amount: IsoMoney,
    foreign_quantities: Vec<ForeignQuantity>,
    closing: JournalSpec,
    opening: Option<JournalSpec>,
    target_root: String,
    missing: Vec<String>,
}

fn db(error: sqlx::Error) -> Status {
    crate::error::internal(error)
}
fn json<T: Serialize>(value: &T) -> Result<serde_json::Value, Status> {
    serde_json::to_value(value).map_err(crate::error::internal)
}
fn decode<T: serde::de::DeserializeOwned>(value: serde_json::Value) -> Result<T, Status> {
    serde_json::from_value(value).map_err(crate::error::internal)
}
fn money(value: Decimal, currency: &str) -> Result<IsoMoney, Status> {
    money_from_decimal(value, currency).map_err(Status::invalid_argument)
}
fn sum(mut values: impl Iterator<Item = IsoMoney>, currency: &str) -> Result<IsoMoney, Status> {
    values.try_fold(money(Decimal::ZERO, currency)?, |sum, value| {
        sum.add(value).map_err(crate::error::money)
    })
}
fn converted(value: IsoMoney, currency: &str, rate: Option<Decimal>) -> Result<IsoMoney, Status> {
    if value.currency().iso_alpha_code == currency {
        return Ok(value);
    }
    let target = money(Decimal::ZERO, currency)?;
    let rate = rate
        .filter(|r| *r > Decimal::ZERO)
        .ok_or_else(|| Status::invalid_argument("Missing conversion rate"))?;
    let converted =
        rusty_money::ExchangeRate::new(value.currency(), target.currency(), Decimal::ONE)
            .and_then(|identity| identity.convert(&value))
            .and_then(|value| value.div(rate))
            .map_err(crate::error::money)?;
    Ok(round_money(
        converted,
        common::proto::komp_ac::table_definition::MoneyRounding::HalfUp,
    ))
}

pub(crate) async fn touches_source(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
) -> Result<bool, Status> {
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM periods target JOIN periods source ON source.id = target.previous_period_id JOIN schemas profile ON profile.id = target.schema_id JOIN profile_modules selection ON selection.scope_name = profile.name AND selection.module_id IN ('carry_basic', 'carry_exact') WHERE source.schema_id = $1)")
        .bind(schema).fetch_one(&mut **tx).await.map_err(db)
}

async fn targets(tx: &mut Transaction<'_, Postgres>, source: i64) -> Result<Vec<i64>, Status> {
    sqlx::query_scalar("SELECT target.id FROM periods target JOIN schemas profile ON profile.id = target.schema_id JOIN profile_modules selection ON selection.scope_name = profile.name AND selection.module_id IN ('carry_basic', 'carry_exact') WHERE target.previous_period_id = $1 AND target.financial_year_id IS NULL ORDER BY target.id")
        .bind(source).fetch_all(&mut **tx).await.map_err(db)
}

async fn source_balances(
    tx: &mut Transaction<'_, Postgres>,
    source: &PeriodContext,
    closing: i64,
    level: usize,
) -> Result<Vec<RootBalance>, Status> {
    let relations = resolve_accounting_relations_for_schema_id(tx, source.schema_id).await?;
    let calculated = periods::calculate_period_balances(
        tx,
        &relations,
        source.id,
        source.schema_id,
        source.start,
        source.end,
        source.previous_period_id,
        &source.currency,
        periods::JournalScope::Posted,
    )
    .await?;
    let tracking = resolve_account_tracking_relation(&mut **tx, &source.profile_name).await?;
    let paths = load_account_numbers(&mut **tx, &tracking).await?;
    let amounts: BTreeMap<_, _> = calculated
        .balances
        .into_iter()
        .map(|b| (b.account_number, b.closing))
        .collect();
    let quantities: BTreeMap<_, _> = calculated
        .denomination_balances
        .into_iter()
        .map(|b| {
            (
                (
                    b.account_number,
                    b.closing.currency().iso_alpha_code.to_string(),
                ),
                b.closing,
            )
        })
        .collect();
    let mut accounts = Vec::new();
    for (id, path) in paths {
        if id == closing {
            continue;
        }
        let amount = amounts
            .get(&path)
            .copied()
            .unwrap_or(money(Decimal::ZERO, &source.currency)?);
        let mut foreign = quantities
            .iter()
            .filter(|((number, currency), value)| {
                number == &path && currency != &source.currency && !value.is_zero()
            })
            .map(|(_, value)| *value);
        let quantity = foreign
            .next()
            .unwrap_or(money(Decimal::ZERO, &source.currency)?);
        accounts.push(AccountBalance {
            account_id: id,
            account: path.to_string(),
            amount,
            quantity,
        });
        for quantity in foreign {
            accounts.push(AccountBalance {
                account_id: id,
                account: path.to_string(),
                amount: money(Decimal::ZERO, &source.currency)?,
                quantity,
            });
        }
    }
    calculation::group(accounts, level)
}

fn closing_spec(
    balance: &RootBalance,
    source: &PeriodContext,
    settings: &Settings,
) -> Result<JournalSpec, Status> {
    let total = sum(balance.accounts.iter().map(|a| a.amount), &source.currency)?;
    let mut lines: Vec<_> = balance
        .accounts
        .iter()
        .map(|a| Line {
            account: a.account_id,
            amount: -a.amount,
            quantity: -a.quantity,
        })
        .collect();
    lines.push(Line {
        account: settings.closing,
        amount: total,
        quantity: money(Decimal::ZERO, &source.currency)?,
    });
    Ok(JournalSpec {
        schema: source.schema_id,
        date: source.end.to_string(),
        description: format!("Closing {}", balance.root),
        lines,
    })
}

async fn opening_spec(
    tx: &mut Transaction<'_, Postgres>,
    target: &PeriodContext,
    settings: &Settings,
    balance: &RootBalance,
    mode: Mode,
) -> Result<(Option<JournalSpec>, String, Vec<String>), Status> {
    let target_root = settings
        .rules
        .get(&balance.root)
        .unwrap_or(&balance.root)
        .clone();
    let tracking = resolve_account_tracking_relation(&mut **tx, &target.profile_name).await?;
    let registered = periods::profit_loss::catalogue_accounts(tx, &target.profile_name).await?;
    let accounts: BTreeMap<_, _> = load_account_numbers(&mut **tx, &tracking)
        .await?
        .into_iter()
        .filter(|(id, _)| registered.contains_key(id))
        .map(|(id, number)| (number.to_string(), id))
        .collect();
    let mut grouped = BTreeMap::<String, (IsoMoney, BTreeMap<String, IsoMoney>)>::new();
    for account in &balance.accounts {
        let number = match mode {
            Mode::Basic => target_root.clone(),
            Mode::Exact => calculation::renumber(&account.account, &balance.root, &target_root)?,
        };
        let value = converted(account.amount, &target.currency, settings.rate)?;
        let entry = grouped
            .entry(number)
            .or_insert((money(Decimal::ZERO, &target.currency)?, BTreeMap::new()));
        entry.0 = entry.0.add(value).map_err(crate::error::money)?;
        if !account.quantity.is_zero() {
            let currency = account.quantity.currency().iso_alpha_code.to_owned();
            let quantity = entry.1.entry(currency).or_insert(money(
                Decimal::ZERO,
                account.quantity.currency().iso_alpha_code,
            )?);
            *quantity = quantity
                .add(account.quantity)
                .map_err(crate::error::money)?;
        }
    }
    let mut missing: Vec<_> = grouped
        .keys()
        .filter(|number| !accounts.contains_key(*number))
        .cloned()
        .collect();
    if !accounts.values().any(|id| *id == settings.opening) {
        missing.push(settings.opening_number.clone());
    }
    if !missing.is_empty() {
        return Ok((None, target_root, missing));
    }
    let mut lines = Vec::new();
    for (number, (amount, quantities)) in grouped {
        if quantities.len() <= 1 {
            let quantity = quantities
                .into_values()
                .next()
                .unwrap_or(money(Decimal::ZERO, &target.currency)?);
            lines.push(Line {
                account: accounts[&number],
                amount,
                quantity,
            });
        } else {
            // Preserve every denomination even when a basic root combines currencies.
            lines.push(Line {
                account: accounts[&number],
                amount,
                quantity: money(Decimal::ZERO, &target.currency)?,
            });
            for quantity in quantities.into_values() {
                lines.push(Line {
                    account: accounts[&number],
                    amount: money(Decimal::ZERO, &target.currency)?,
                    quantity,
                });
            }
        }
    }
    let total = sum(lines.iter().map(|line| line.amount), &target.currency)?;
    lines.push(Line {
        account: settings.opening,
        amount: -total,
        quantity: money(Decimal::ZERO, &target.currency)?,
    });
    Ok((
        Some(JournalSpec {
            schema: target.schema_id,
            date: target.start.to_string(),
            description: format!("Opening {target_root}"),
            lines,
        }),
        target_root,
        missing,
    ))
}

async fn post(
    tx: &mut Transaction<'_, Postgres>,
    run: i64,
    spec: &JournalSpec,
    actor: Uuid,
    reverse: bool,
) -> Result<i64, Status> {
    let relations = resolve_accounting_relations_for_schema_id(tx, spec.schema).await?;
    let date: Date = spec
        .date
        .parse()
        .map_err(|error: jiff::Error| Status::invalid_argument(error.to_string()))?;
    let period = lifecycle::lookup_accounting_period(tx, spec.schema, date).await?;
    let currency = spec
        .lines
        .first()
        .ok_or_else(|| crate::error::internal("Empty carry journal"))?
        .amount
        .currency()
        .iso_alpha_code;
    let description = if reverse {
        format!("Reversal of {}", spec.description)
    } else {
        spec.description.clone()
    };
    let journal: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!("INSERT INTO {} (schema_id, journal_name, currency, description, accounting_period_id) VALUES ($1, $2, $3, $4, $5) RETURNING id", relations.journal_books_storage())))
        .bind(spec.schema).bind(format!("C{}", &Uuid::new_v4().simple().to_string()[..9])).bind(currency).bind(&description).bind(period).fetch_one(&mut **tx).await.map_err(db)?;
    let table: i64 = sqlx::query_scalar(
        "SELECT definition.id FROM table_definitions definition
         JOIN carry_account_runs run ON run.schema_id = definition.schema_id
         WHERE run.id = $1 AND definition.canonical_table_name = 'carry_account_runs' AND NOT definition.deleted",
    ).bind(run).fetch_one(&mut **tx).await.map_err(db)?;
    for (index, line) in spec.lines.iter().enumerate() {
        let side = Side::for_balance(*line.amount.amount(), *line.quantity.amount());
        let quantity = if side == Side::Credit {
            -line.quantity
        } else {
            line.quantity
        };
        let foreign = !line.quantity.is_zero();
        let side = if reverse { side.opposite() } else { side };
        let id: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!("INSERT INTO {} (schema_id, journal_book_id, line_number, account_ref, side, amount, description, original_currency, original_amount, conversion_evidence_id, conversion_table_definition_id, posting_date) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12) RETURNING id", relations.journal_lines_storage())))
            .bind(spec.schema).bind(journal).bind(i32::try_from(index + 1).map_err(crate::error::internal)?).bind(line.account).bind(side.code()).bind(*line.amount.abs().amount()).bind(&description)
            .bind(foreign.then_some(quantity.currency().iso_alpha_code)).bind(foreign.then_some(*quantity.amount())).bind(foreign.then_some(run)).bind(foreign.then_some(table)).bind(date.to_sqlx()).fetch_one(&mut **tx).await.map_err(db)?;
        record_journal_lines(tx, &relations, &[id]).await?;
    }
    crate::modules::accounting::posting::refresh_journal_totals(tx, &relations, journal).await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {} SET closed_at = CURRENT_TIMESTAMP, closed_by = $2 WHERE id = $1",
        relations.journal_books_storage()
    )))
    .bind(journal)
    .bind(actor)
    .execute(&mut **tx)
    .await
    .map_err(db)?;
    crate::search::enqueue_search_index_job(
        tx,
        relations.profile_name(),
        common::search::JOURNAL_TABLE_NAME,
        journal,
        crate::search::SearchIndexOperation::Upsert,
    )
    .await
    .map_err(crate::error::internal)?;
    Ok(journal)
}

pub(crate) async fn post_close(
    tx: &mut Transaction<'_, Postgres>,
    source_id: i64,
    actor: Uuid,
) -> Result<(), Status> {
    for id in targets(tx, source_id).await? {
        let source = load_period_context(tx, source_id).await?;
        let target = load_period_context(tx, id).await?;
        let settings = settings::load(tx, &target).await?;
        refresh(tx, &source, &target, settings.as_ref(), actor).await?;
    }
    Ok(())
}

pub(super) async fn refresh(
    tx: &mut Transaction<'_, Postgres>,
    source: &PeriodContext,
    target: &PeriodContext,
    settings: Option<&Settings>,
    actor: Uuid,
) -> Result<(), Status> {
    lifecycle::lock_schema_periods_exclusive(tx, target.schema_id).await?;
    lifecycle::ensure_profile_unapproved(tx, target.schema_id, "changed").await?;
    periods::closing::ensure_openings_mutable(tx, target.id).await?;
    if target.status != periods::PeriodStatus::Open {
        return Err(Status::failed_precondition("Target carry period is closed"));
    }
    let active = sqlx::query("SELECT id, settings_snapshot FROM carry_account_runs WHERE target_period_id = $1 AND reversed_at IS NULL FOR UPDATE")
        .bind(target.id).fetch_optional(&mut **tx).await.map_err(db)?;
    if let Some(active) = active {
        let run: i64 = active.try_get("id").map_err(db)?;
        let old: Settings = decode(active.try_get("settings_snapshot").map_err(db)?)?;
        if Some(&old) == settings {
            return Ok(());
        }
        if let Some(settings) = settings {
            if old.closing == settings.closing && old.level == settings.level {
                let rows = sqlx::query("SELECT DISTINCT ON (root) id, evidence, opening_journal_id FROM carry_account_rows WHERE run_id = $1 ORDER BY root, id DESC").bind(run).fetch_all(&mut **tx).await.map_err(db)?;
                let mode = super::mode(tx, target.schema_id)
                    .await?
                    .ok_or_else(|| Status::failed_precondition("Year carry is disabled"))?;
                for row in rows {
                    let mut evidence: Evidence = decode(row.try_get("evidence").map_err(db)?)?;
                    let (opening, root, missing) =
                        opening_spec(tx, target, settings, &evidence.balance, mode).await?;
                    if evidence.opening == opening
                        && evidence.target_root == root
                        && evidence.missing == missing
                    {
                        continue;
                    }
                    let previous_journal: Option<i64> =
                        row.try_get("opening_journal_id").map_err(db)?;
                    if previous_journal.is_some() {
                        let previous = evidence
                            .opening
                            .as_ref()
                            .ok_or_else(|| crate::error::internal("Opening evidence missing"))?;
                        let reversal = post(tx, run, previous, actor, true).await?;
                        let row_id: i64 = row.try_get("id").map_err(db)?;
                        sqlx::query(
                            "UPDATE carry_account_rows SET opening_reversal_id = $2 WHERE id = $1",
                        )
                        .bind(row_id)
                        .bind(reversal)
                        .execute(&mut **tx)
                        .await
                        .map_err(db)?;
                    }
                    evidence.opening = opening;
                    evidence.target_root = root;
                    evidence.missing = missing;
                    let journal = if let Some(spec) = &evidence.opening {
                        Some(post(tx, run, spec, actor, false).await?)
                    } else {
                        None
                    };
                    // Keep superseded rows so every generated journal remains guarded and classified.
                    sqlx::query("INSERT INTO carry_account_rows (run_id, root, evidence, opening_journal_id) VALUES ($1, $2, $3, $4)")
                        .bind(run).bind(&evidence.balance.root).bind(json(&evidence)?).bind(journal).execute(&mut **tx).await.map_err(db)?;
                }
                sqlx::query("UPDATE carry_account_runs SET settings_snapshot = $2 WHERE id = $1")
                    .bind(run)
                    .bind(json(settings)?)
                    .execute(&mut **tx)
                    .await
                    .map_err(db)?;
                return Ok(());
            }
        }
        reverse_rows(tx, run, actor, true).await?;
        sqlx::query("UPDATE carry_account_runs SET reversed_at = CURRENT_TIMESTAMP WHERE id = $1")
            .bind(run)
            .execute(&mut **tx)
            .await
            .map_err(db)?;
    }
    let Some(settings) = settings else {
        return Ok(());
    };
    let mode = super::mode(tx, target.schema_id)
        .await?
        .ok_or_else(|| Status::failed_precondition("Year carry is disabled"))?;
    let balances = source_balances(tx, source, settings.closing, settings.level).await?;
    let run: i64 = sqlx::query_scalar("INSERT INTO carry_account_runs (schema_id, source_schema_id, target_period_id, source_period_id, settings_snapshot, created_by) VALUES ($1, $2, $3, $4, $5, $6) RETURNING id")
        .bind(target.schema_id).bind(source.schema_id).bind(target.id).bind(source.id).bind(json(settings)?).bind(actor).fetch_one(&mut **tx).await.map_err(db)?;
    for balance in balances {
        let closing = closing_spec(&balance, source, settings)?;
        let closing_id = post(tx, run, &closing, actor, false).await?;
        let (opening, target_root, missing) =
            opening_spec(tx, target, settings, &balance, mode).await?;
        let opening_id = if let Some(spec) = &opening {
            Some(post(tx, run, spec, actor, false).await?)
        } else {
            None
        };
        let visible_amount = sum(
            balance.accounts.iter().map(|account| account.amount),
            &source.currency,
        )?;
        let foreign_quantities = quantities(&balance)?
            .into_iter()
            .map(ForeignQuantity)
            .collect();
        let evidence = Evidence {
            balance,
            visible_amount,
            foreign_quantities,
            closing,
            opening,
            target_root,
            missing,
        };
        sqlx::query("INSERT INTO carry_account_rows (run_id, root, evidence, closing_journal_id, opening_journal_id) VALUES ($1, $2, $3, $4, $5)")
            .bind(run).bind(&evidence.balance.root).bind(json(&evidence)?).bind(closing_id).bind(opening_id).execute(&mut **tx).await.map_err(db)?;
    }
    Ok(())
}

async fn reverse_rows(
    tx: &mut Transaction<'_, Postgres>,
    run: i64,
    actor: Uuid,
    closing: bool,
) -> Result<(), Status> {
    let rows = sqlx::query("SELECT id, evidence, closing_journal_id, opening_journal_id, closing_reversal_id, opening_reversal_id FROM carry_account_rows WHERE run_id = $1 ORDER BY id")
        .bind(run).fetch_all(&mut **tx).await.map_err(db)?;
    for row in rows {
        let id: i64 = row.try_get("id").map_err(db)?;
        let evidence: Evidence = decode(row.try_get("evidence").map_err(db)?)?;
        let opening_id: Option<i64> = row.try_get("opening_journal_id").map_err(db)?;
        let opening_reversal: Option<i64> = row.try_get("opening_reversal_id").map_err(db)?;
        if opening_id.is_some() && opening_reversal.is_none() {
            let spec = evidence
                .opening
                .as_ref()
                .ok_or_else(|| crate::error::internal("Opening evidence missing"))?;
            let journal = post(tx, run, spec, actor, true).await?;
            sqlx::query("UPDATE carry_account_rows SET opening_reversal_id = $2 WHERE id = $1")
                .bind(id)
                .bind(journal)
                .execute(&mut **tx)
                .await
                .map_err(db)?;
        }
        let closing_id: Option<i64> = row.try_get("closing_journal_id").map_err(db)?;
        let closing_reversal: Option<i64> = row.try_get("closing_reversal_id").map_err(db)?;
        if closing && closing_id.is_some() && closing_reversal.is_none() {
            let journal = post(tx, run, &evidence.closing, actor, true).await?;
            sqlx::query("UPDATE carry_account_rows SET closing_reversal_id = $2 WHERE id = $1")
                .bind(id)
                .bind(journal)
                .execute(&mut **tx)
                .await
                .map_err(db)?;
        }
    }
    Ok(())
}

pub(crate) async fn reverse_on_reopen(
    tx: &mut Transaction<'_, Postgres>,
    source: i64,
    actor: Uuid,
) -> Result<(), Status> {
    let target_ids = targets(tx, source).await?;
    if target_ids.is_empty() {
        return Ok(());
    }
    for id in target_ids {
        let target = load_period_context(tx, id).await?;
        lifecycle::lock_schema_periods_exclusive(tx, target.schema_id).await?;
        lifecycle::ensure_profile_unapproved(tx, target.schema_id, "changed").await?;
        periods::closing::ensure_openings_mutable(tx, id).await?;
        if target.status != periods::PeriodStatus::Open {
            return Err(Status::failed_precondition(
                "Reopen the successor year first",
            ));
        }
        let runs: Vec<i64> = sqlx::query_scalar("SELECT id FROM carry_account_runs WHERE target_period_id = $1 AND reversed_at IS NULL FOR UPDATE").bind(id).fetch_all(&mut **tx).await.map_err(db)?;
        for run in runs {
            reverse_rows(tx, run, actor, true).await?;
            sqlx::query(
                "UPDATE carry_account_runs SET reversed_at = CURRENT_TIMESTAMP WHERE id = $1",
            )
            .bind(run)
            .execute(&mut **tx)
            .await
            .map_err(db)?;
        }
    }
    Ok(())
}

pub(crate) async fn ensure_not_generated(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    journal: i64,
) -> Result<(), Status> {
    if super::mode(tx, schema).await?.is_none() && !touches_source(tx, schema).await? {
        return Ok(());
    }
    let generated: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM carry_account_rows row JOIN carry_account_runs run ON run.id = row.run_id WHERE (run.schema_id = $1 AND (row.opening_journal_id = $2 OR row.opening_reversal_id = $2)) OR (run.source_schema_id = $1 AND (row.closing_journal_id = $2 OR row.closing_reversal_id = $2)))")
        .bind(schema).bind(journal).fetch_one(&mut **tx).await.map_err(db)?;
    if generated {
        return Err(Status::failed_precondition(
            "Generated year carry journals cannot be changed",
        ));
    }
    Ok(())
}

fn quantities(balance: &RootBalance) -> Result<Vec<IsoMoney>, Status> {
    let mut totals = BTreeMap::<String, IsoMoney>::new();
    for account in &balance.accounts {
        if account.quantity.is_zero() {
            continue;
        }
        let currency = account.quantity.currency().iso_alpha_code;
        let total = totals
            .entry(currency.to_owned())
            .or_insert(money(Decimal::ZERO, currency)?);
        *total = total.add(account.quantity).map_err(crate::error::money)?;
    }
    Ok(totals.into_values().collect())
}
fn issue(
    kind: CarryAccountsIssueKind,
    root: &str,
    account: &str,
    amount: Option<IsoMoney>,
) -> CarryAccountsIssue {
    CarryAccountsIssue {
        kind: kind.into(),
        root: root.into(),
        account: account.into(),
        amount: amount.as_ref().map(money_to_proto),
    }
}

pub async fn list_carry_accounts(
    pool: &PgPool,
    request: ListCarryAccountsRequest,
) -> Result<ListCarryAccountsResponse, Status> {
    if request.target_period_id <= 0 {
        return Err(Status::invalid_argument("Invalid target period"));
    }
    let mut tx = pool.begin().await.map_err(db)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await
        .map_err(db)?;
    let target = load_period_context(&mut tx, request.target_period_id).await?;
    if super::mode(&mut tx, target.schema_id).await?.is_none() {
        return Err(Status::failed_precondition(
            "Select carry_basic or carry_exact in the target profile",
        ));
    }
    let settings = settings::load(&mut tx, &target).await?;
    let mut report = ListCarryAccountsResponse::default();
    let Some(settings) = settings else {
        report
            .issues
            .push(issue(CarryAccountsIssueKind::MissingSettings, "", "", None));
        return Ok(report);
    };
    report.settings = Some(CarryAccountsSettings {
        target_period_id: target.id,
        source_period_id: settings.source,
        closing_account: settings.closing_number.clone(),
        opening_account: settings.opening_number.clone(),
        root_level: settings.level as u32,
        conversion_rate: settings
            .rate
            .as_ref()
            .map(crate::column_types::money::format_decimal)
            .unwrap_or_default(),
        conversion_reason: settings.reason.clone().unwrap_or_default(),
        rules: settings
            .rules
            .iter()
            .map(|(source, target)| CarryAccountsRule {
                source_root: source.clone(),
                target_root: target.clone(),
            })
            .collect(),
    });
    let run: Option<i64> = sqlx::query_scalar("SELECT id FROM carry_account_runs WHERE target_period_id = $1 AND reversed_at IS NULL ORDER BY id DESC LIMIT 1").bind(target.id).fetch_optional(&mut *tx).await.map_err(db)?;
    let Some(run) = run else {
        return Ok(report);
    };
    let rows = sqlx::query("SELECT DISTINCT ON (root) root, evidence, opening_journal_id FROM carry_account_rows WHERE run_id = $1 ORDER BY root, id DESC").bind(run).fetch_all(&mut *tx).await.map_err(db)?;
    let closing: BTreeMap<String, i64> = sqlx::query_as::<_, (String, i64)>("SELECT root, closing_journal_id FROM carry_account_rows WHERE run_id = $1 AND closing_journal_id IS NOT NULL AND closing_reversal_id IS NULL").bind(run).fetch_all(&mut *tx).await.map_err(db)?.into_iter().collect();
    report.closing_journal_ids = closing.values().copied().collect();
    for row in rows {
        let evidence: Evidence = decode(row.try_get("evidence").map_err(db)?)?;
        let root = &evidence.balance.root;
        let closing_id = closing.get(root).copied().unwrap_or_default();
        let opening_id: Option<i64> = row.try_get("opening_journal_id").map_err(db)?;
        if let Some(id) = opening_id {
            report.opening_journal_ids.push(id);
        }
        let source_currency = evidence
            .balance
            .accounts
            .first()
            .ok_or_else(|| crate::error::internal("Empty carry root"))?
            .amount
            .currency()
            .iso_alpha_code;
        let total = sum(
            evidence.balance.accounts.iter().map(|a| a.amount),
            source_currency,
        )?;
        let opening_total = sum(
            evidence
                .balance
                .accounts
                .iter()
                .map(|a| converted(a.amount, &target.currency, settings.rate))
                .collect::<Result<Vec<_>, _>>()?
                .into_iter(),
            &target.currency,
        )?;
        report.visible_rows.push(CarryAccountsRow {
            root: root.clone(),
            account: settings.closing_number.clone(),
            target_account: evidence.target_root.clone(),
            amount: Some(money_to_proto(&evidence.visible_amount)),
            opening_amount: Some(money_to_proto(&opening_total)),
            foreign_quantities: evidence
                .foreign_quantities
                .iter()
                .map(|quantity| money_to_proto(&quantity.0))
                .collect(),
            closing_journal_id: closing_id,
            opening_journal_id: opening_id.unwrap_or_default(),
        });
        let mut internal = BTreeMap::<String, (IsoMoney, Vec<IsoMoney>)>::new();
        for account in &evidence.balance.accounts {
            let entry = internal
                .entry(account.account.clone())
                .or_insert((money(Decimal::ZERO, source_currency)?, Vec::new()));
            entry.0 = entry.0.add(account.amount).map_err(crate::error::money)?;
            if !account.quantity.is_zero() {
                entry.1.push(account.quantity);
            }
        }
        for (account, (amount, foreign)) in internal {
            report.internal_rows.push(CarryAccountsRow {
                root: root.clone(),
                account: account.clone(),
                target_account: calculation::renumber(&account, root, &evidence.target_root)?,
                amount: Some(money_to_proto(&amount)),
                opening_amount: Some(money_to_proto(&converted(
                    amount,
                    &target.currency,
                    settings.rate,
                )?)),
                foreign_quantities: foreign.iter().map(money_to_proto).collect(),
                closing_journal_id: closing_id,
                opening_journal_id: opening_id.unwrap_or_default(),
            });
        }
        for number in &evidence.missing {
            report.issues.push(issue(
                CarryAccountsIssueKind::MissingTarget,
                root,
                number,
                None,
            ));
        }
        let closed_total = evidence
            .closing
            .lines
            .last()
            .ok_or_else(|| crate::error::internal("Closing control row missing"))?
            .amount;
        if total != closed_total || total != evidence.visible_amount {
            report.issues.push(issue(
                CarryAccountsIssueKind::InternalMismatch,
                root,
                "",
                Some(
                    total
                        .sub(if total != evidence.visible_amount {
                            evidence.visible_amount
                        } else {
                            closed_total
                        })
                        .map_err(crate::error::money)?,
                ),
            ));
        }
        let internal_quantities = quantities(&evidence.balance)?;
        let stored_quantities: Vec<_> = evidence
            .foreign_quantities
            .iter()
            .map(|quantity| quantity.0)
            .collect();
        if internal_quantities != stored_quantities {
            report.issues.push(issue(
                CarryAccountsIssueKind::InternalMismatch,
                root,
                "",
                None,
            ));
        }
    }
    let source = load_period_context(&mut tx, settings.source).await?;
    let relations = resolve_accounting_relations_for_schema_id(&mut tx, source.schema_id).await?;
    let tracking = resolve_account_tracking_relation(&mut *tx, &source.profile_name).await?;
    let closing_effects: BTreeMap<String, Decimal> = sqlx::query_as::<_, (String, Decimal)>(sqlx::AssertSqlSafe(format!(
        "SELECT account.number, SUM(CASE line.side WHEN 'debit' THEN line.amount ELSE -line.amount END)
         FROM carry_account_rows row JOIN carry_account_runs run ON run.id = row.run_id
         JOIN {} journal ON journal.id = row.closing_journal_id
         JOIN {} line ON line.journal_book_id = journal.id
         JOIN {} account ON account.id = line.account_ref
         WHERE run.id = $1 AND row.closing_reversal_id IS NULL AND NOT line.deleted
           AND journal.closed_at IS NOT NULL GROUP BY account.number",
        relations.journal_books(), relations.journal_lines(), tracking.table(),
    ))).bind(run).fetch_all(&mut *tx).await.map_err(db)?.into_iter().collect();
    let calculated = periods::calculate_period_balances(
        &mut tx,
        &relations,
        source.id,
        source.schema_id,
        source.start,
        source.end,
        source.previous_period_id,
        &source.currency,
        periods::JournalScope::Posted,
    )
    .await?;
    for balance in calculated.balances {
        let number = balance.account_number.to_string();
        let actual = balance
            .closing
            .add(money(
                closing_effects.get(&number).copied().unwrap_or_default(),
                &source.currency,
            )?)
            .map_err(crate::error::money)?;
        if actual.is_zero() {
            continue;
        }
        let kind = if number == settings.closing_number {
            CarryAccountsIssueKind::ClosingAccountBalance
        } else {
            CarryAccountsIssueKind::LeftNonzero
        };
        report.issues.push(issue(kind, "", &number, Some(actual)));
    }
    let foreign_effects: BTreeMap<(String, String), Decimal> = sqlx::query_as::<_, (String, String, Decimal)>(sqlx::AssertSqlSafe(format!(
        "SELECT account.number, line.original_currency, SUM(CASE line.side WHEN 'debit' THEN line.original_amount ELSE -line.original_amount END)
         FROM carry_account_rows row JOIN carry_account_runs run ON run.id = row.run_id
         JOIN {} journal ON journal.id = row.closing_journal_id
         JOIN {} line ON line.journal_book_id = journal.id
         JOIN {} account ON account.id = line.account_ref
         WHERE run.id = $1 AND row.closing_reversal_id IS NULL AND NOT line.deleted
           AND journal.closed_at IS NOT NULL AND line.original_currency IS NOT NULL
         GROUP BY account.number, line.original_currency",
        relations.journal_books(), relations.journal_lines(), tracking.table(),
    ))).bind(run).fetch_all(&mut *tx).await.map_err(db)?.into_iter().map(|(account, currency, value)| ((account, currency), value)).collect();
    for balance in calculated.denomination_balances {
        let number = balance.account_number.to_string();
        let currency = balance.closing.currency().iso_alpha_code;
        let effect = foreign_effects
            .get(&(number.clone(), currency.to_owned()))
            .copied()
            .unwrap_or_default();
        let actual = balance
            .closing
            .add(money(effect, currency)?)
            .map_err(crate::error::money)?;
        if !actual.is_zero() {
            report.issues.push(issue(
                CarryAccountsIssueKind::LeftNonzero,
                "",
                &number,
                Some(actual),
            ));
        }
    }
    let relations = resolve_accounting_relations_for_schema_id(&mut tx, target.schema_id).await?;
    let calculated = periods::calculate_period_balances(
        &mut tx,
        &relations,
        target.id,
        target.schema_id,
        target.start,
        target.end,
        target.previous_period_id,
        &target.currency,
        periods::JournalScope::Posted,
    )
    .await?;
    if let Some(balance) = calculated.balances.into_iter().find(|balance| {
        balance.account_number.as_str() == settings.opening_number && !balance.closing.is_zero()
    }) {
        report.issues.push(issue(
            CarryAccountsIssueKind::OpeningAccountBalance,
            "",
            &settings.opening_number,
            Some(balance.closing),
        ));
    }
    tx.commit().await.map_err(db)?;
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn carry_accounts_converts_book_values_and_preserves_foreign_quantities() {
        let eur = money(Decimal::from(25), "EUR").unwrap();
        let usd = converted(eur, "USD", Some(Decimal::from(2))).unwrap();
        assert_eq!(*usd.amount(), Decimal::new(1250, 2));
        assert_eq!(usd.currency().iso_alpha_code, "USD");
        let root = RootBalance {
            root: "311".into(),
            accounts: vec![AccountBalance {
                account_id: 1,
                account: "311101".into(),
                amount: eur,
                quantity: money(Decimal::from(100), "CZK").unwrap(),
            }],
        };
        let quantities = quantities(&root).unwrap();
        assert_eq!(quantities.len(), 1);
        assert_eq!(*quantities[0].amount(), Decimal::from(100));
        assert_eq!(quantities[0].currency().iso_alpha_code, "CZK");
    }
}

#[cfg(test)]
mod quantity_tests {
    use super::*;

    #[test]
    fn carry_accounts_keeps_each_foreign_currency_separate_in_one_root() {
        let balance = RootBalance {
            root: "311".into(),
            accounts: [
                ("311101", 10, "USD", 20),
                ("311102", -5, "CZK", -100),
                ("311103", 7, "USD", 15),
            ]
            .into_iter()
            .map(|(account, amount, currency, quantity)| AccountBalance {
                account_id: 1,
                account: account.into(),
                amount: money(Decimal::from(amount), "EUR").unwrap(),
                quantity: money(Decimal::from(quantity), currency).unwrap(),
            })
            .collect(),
        };
        let quantities = quantities(&balance).unwrap();
        let values: BTreeMap<_, _> = quantities
            .into_iter()
            .map(|value| (value.currency().iso_alpha_code, *value.amount()))
            .collect();
        assert_eq!(values["USD"], Decimal::from(35));
        assert_eq!(values["CZK"], Decimal::from(-100));
        assert_eq!(
            *sum(balance.accounts.iter().map(|account| account.amount), "EUR")
                .unwrap()
                .amount(),
            Decimal::from(12)
        );
    }
}
