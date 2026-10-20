use crate::catalog::shared::schema_qualifier::quote_identifier as quote;
use std::collections::BTreeMap;

use jiff::civil::Date;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sqlx::{Postgres, Row, Transaction};
use tonic::Status;
use uuid::Uuid;

use crate::column_types::stored_money::StoredMoney;
use crate::modules::accounting::accounts::tracking::{
    load_account_paths, resolve_account_tracking_relation,
};
use crate::modules::accounting::relations::AccountingRelations;
use crate::modules::accounting::transfer_policy::{self, Operation, TransferPolicy};

pub(crate) const CLOSING_ACCOUNTS: &str = "accounting_closing_accounts";

fn db(error: sqlx::Error) -> Status {
    crate::error::internal(error)
}
#[derive(Clone, Debug, Serialize, Deserialize)]
struct Transfer {
    result_account: i64,
    currency: String,
    date: String,
    balances: Vec<(i64, Decimal)>,
    denominations: BTreeMap<i64, (String, Decimal)>,
}

pub(crate) async fn guard_mutation(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
) -> Result<(), Status> {
    let schema = sqlx::query_scalar::<_, i64>(
        "SELECT schema_id FROM table_definitions WHERE id = $1 AND canonical_table_name IN ($2, $3) AND table_kind = 'system'",
    ).bind(table_id).bind(super::profit_loss_setup::TABLE).bind(CLOSING_ACCOUNTS).fetch_optional(&mut **tx).await.map_err(db)?;
    if let Some(schema) = schema {
        super::lifecycle::lock_schema_periods_exclusive(tx, schema).await?;
        super::lifecycle::ensure_profile_unapproved(tx, schema, "reconfigured").await?;
        let closed: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM accounting_periods WHERE schema_id = $1 AND financial_year_id IS NULL AND status = 'closed')")
            .bind(schema).fetch_one(&mut **tx).await.map_err(db)?;
        if closed {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-d637d7fec23f",
            ));
        }
    }
    Ok(())
}

pub(crate) async fn catalogue_accounts(
    tx: &mut Transaction<'_, Postgres>,
    profile: &str,
) -> Result<BTreeMap<i64, Option<String>>, Status> {
    let (table_id, table, account_column) =
        crate::modules::accounting::reports::report_catalogue(&mut **tx, profile).await?;
    let columns: Vec<String> = sqlx::query_scalar("SELECT physical_name FROM table_definition_columns WHERE table_definition_id = $1 AND LOWER(field_type) = 'account_statement_class'")
        .bind(table_id).fetch_all(&mut **tx).await.map_err(db)?;
    let class = match columns.as_slice() {
        [column] => format!("source.{}", quote(column)),
        [] => "NULL::text".to_string(),
        _ => {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-57758c48675f",
            ));
        }
    };
    let tracking = resolve_account_tracking_relation(&mut **tx, profile).await?;
    let rows: Vec<(i64, Option<String>)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT account.id, {class} FROM {}.{} source JOIN {} account ON account.id = source.{} WHERE source.deleted = FALSE AND account.deleted = FALSE",
        quote(profile), quote(&table), tracking.table(), quote(&account_column),
    ))).fetch_all(&mut **tx).await.map_err(db)?;
    let mut accounts = BTreeMap::new();
    for (id, class) in rows {
        if accounts.insert(id, class).is_some() {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-c38099d4d8b7",
            ));
        }
    }
    Ok(accounts)
}

async fn configured_account(
    tx: &mut Transaction<'_, Postgres>,
    profile: &str,
) -> Result<Option<i64>, Status> {
    let accounts: Vec<i64> = sqlx::query_scalar(
        "SELECT result_account FROM profit_loss_transfer_rules WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) AND deleted = FALSE",
    ).bind(profile).fetch_all(&mut **tx).await.map_err(db)?;
    match accounts.as_slice() {
        [] => Ok(None),
        [account] => Ok(Some(*account)),
        _ => Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-c5727d47b5f5",
        )),
    }
}

fn validate_destination(
    accounts: &BTreeMap<i64, Option<String>>,
    destination: i64,
    policy: &TransferPolicy,
) -> Result<(), Status> {
    let classification = accounts.get(&destination).ok_or_else(|| {
        Status::failed_precondition("The closing destination must be a registered account")
    })?;
    if !policy.allows(
        Operation::Destination,
        transfer_policy::class(classification.as_deref())?,
    ) {
        return Err(Status::failed_precondition(
            "The closing destination's account class is disabled by the accounting transfer policy",
        ));
    }
    Ok(())
}

async fn validate_destination_currency(
    tx: &mut Transaction<'_, Postgres>,
    profile: &str,
    destination: i64,
) -> Result<(), Status> {
    let tracking = resolve_account_tracking_relation(&mut **tx, profile).await?;
    let valid: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT EXISTS (SELECT 1 FROM {} account JOIN schemas profile ON profile.id = account.schema_id WHERE account.id = $1 AND account.denomination_currency = profile.accounting_currency)",
        tracking.table(),
    ))).bind(destination).fetch_one(&mut **tx).await.map_err(db)?;
    if !valid {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-2937bce1badd",
        ));
    }
    Ok(())
}

async fn selected_accounts(
    tx: &mut Transaction<'_, Postgres>,
    profile: &str,
) -> Result<Vec<i64>, Status> {
    sqlx::query_scalar("SELECT account FROM accounting_closing_accounts WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) AND NOT deleted")
        .bind(profile).fetch_all(&mut **tx).await.map_err(db)
}

fn validate_selected_accounts(
    accounts: &BTreeMap<i64, Option<String>>,
    selected: &[i64],
    destination: Option<i64>,
    policy: &TransferPolicy,
) -> Result<(), Status> {
    for account in selected {
        let classification = accounts.get(account).ok_or_else(|| {
            Status::failed_precondition("An additional closing account must be registered")
        })?;
        if Some(*account) == destination {
            return Err(Status::failed_precondition(
                "The closing destination cannot also be an additional closing source",
            ));
        }
        if !policy.allows(
            Operation::Close,
            transfer_policy::class(classification.as_deref())?,
        ) {
            return Err(Status::failed_precondition(
                "This closing account requires the superadmin to enable unrestricted accounting transfers",
            ));
        }
    }
    Ok(())
}

pub(crate) async fn validate_configuration(
    tx: &mut Transaction<'_, Postgres>,
    profile: &str,
    table_id: i64,
) -> Result<(), Status> {
    let relevant: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM table_definitions WHERE id = $1 AND canonical_table_name IN ($2, $3)) OR EXISTS (SELECT 1 FROM profile_account_definitions WHERE table_definition_id = $1)",
    ).bind(table_id).bind(super::profit_loss_setup::TABLE).bind(CLOSING_ACCOUNTS).fetch_one(&mut **tx).await.map_err(db)?;
    if relevant {
        let schema_id: i64 = sqlx::query_scalar("SELECT id FROM schemas WHERE name = $1")
            .bind(profile)
            .fetch_one(&mut **tx)
            .await
            .map_err(db)?;
        let policy = transfer_policy::load(tx, schema_id).await?;
        let accounts = catalogue_accounts(tx, profile).await?;
        let destination = configured_account(tx, profile).await?;
        if let Some(destination) = destination {
            validate_destination(&accounts, destination, &policy)?;
            validate_destination_currency(tx, profile, destination).await?;
        }
        let editing_selection: bool = sqlx::query_scalar(
            "SELECT canonical_table_name = $2 FROM table_definitions WHERE id = $1",
        )
        .bind(table_id)
        .bind(CLOSING_ACCOUNTS)
        .fetch_one(&mut **tx)
        .await
        .map_err(db)?;
        if policy.unrestricted_transfers || editing_selection {
            validate_selected_accounts(
                &accounts,
                &selected_accounts(tx, profile).await?,
                destination,
                &policy,
            )?;
        }
    }
    Ok(())
}

pub(crate) async fn ensure_account_not_configured(
    tx: &mut Transaction<'_, Postgres>,
    profile: &str,
    account: i64,
) -> Result<(), Status> {
    if configured_account(tx, profile).await? == Some(account)
        || selected_accounts(tx, profile).await?.contains(&account)
    {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-1f8dd3849ce2",
        ));
    }
    Ok(())
}

fn direct_balances(
    balances: &[super::CalculatedAccountBalance],
) -> Result<BTreeMap<Vec<String>, Decimal>, Status> {
    let mut direct: BTreeMap<_, _> = balances
        .iter()
        .map(|b| (b.account_segments.clone(), b.closing))
        .collect();
    for balance in balances {
        let path = &balance.account_segments;
        if path.len() > 1 {
            let parent = direct
                .get_mut(&path[..path.len() - 1])
                .ok_or_else(|| crate::error::internal("Missing balance ancestor"))?;
            *parent = parent.sub(balance.closing).map_err(crate::error::money)?;
        }
    }
    Ok(direct
        .into_iter()
        .map(|(path, money)| (path, *money.amount()))
        .collect())
}

pub(crate) async fn post_close(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
    period_id: i64,
    start: Date,
    end: Date,
    previous: Option<i64>,
    currency: &str,
    actor: Uuid,
) -> Result<(), Status> {
    let active: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM accounting_profit_loss_transfer_runs WHERE period_id = $1 AND reversed_at IS NULL)")
        .bind(period_id).fetch_one(&mut **tx).await.map_err(db)?;
    if active {
        return Ok(());
    }
    let policy = transfer_policy::load(tx, relations.schema_id()).await?;
    let destination = configured_account(tx, relations.profile_name())
        .await?
        .ok_or_else(|| {
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-1e82c01b2b7a")
        })?;
    let accounts = catalogue_accounts(tx, relations.profile_name()).await?;
    validate_destination(&accounts, destination, &policy)?;
    validate_destination_currency(tx, relations.profile_name(), destination).await?;
    let selected = if policy.unrestricted_transfers {
        selected_accounts(tx, relations.profile_name()).await?
    } else {
        Vec::new()
    };
    validate_selected_accounts(&accounts, &selected, Some(destination), &policy)?;
    let calculated = super::calculate_period_balances(
        tx,
        relations,
        period_id,
        relations.schema_id(),
        start,
        end,
        previous,
        currency,
        super::JournalScope::Posted,
    )
    .await?;
    let direct = direct_balances(&calculated.balances)?;
    let tracking = resolve_account_tracking_relation(&mut **tx, relations.profile_name()).await?;
    let paths = load_account_paths(&mut **tx, &tracking).await?;
    let quantities: BTreeMap<_, _> = calculated
        .denomination_balances
        .iter()
        .map(|balance| {
            (
                (
                    balance.account_segments.clone(),
                    balance.closing.currency().iso_alpha_code.to_string(),
                ),
                *balance.closing.amount(),
            )
        })
        .collect();
    let currencies: BTreeMap<i64, String> =
        sqlx::query_as::<_, (i64, String)>(sqlx::AssertSqlSafe(format!(
            "SELECT id, denomination_currency FROM {} WHERE NOT deleted",
            tracking.table(),
        )))
        .fetch_all(&mut **tx)
        .await
        .map_err(db)?
        .into_iter()
        .collect();
    let mut balances = Vec::new();
    let mut denominations = BTreeMap::new();
    for (account, path) in paths {
        let balance = direct.get(&path).copied().unwrap_or_default();
        let denomination = currencies
            .get(&account)
            .ok_or_else(|| crate::error::internal("Account denomination is missing"))?;
        let quantity = quantities
            .get(&(path.clone(), denomination.clone()))
            .copied()
            .unwrap_or_default();
        if (balance.is_zero() && quantity.is_zero()) || account == destination {
            continue;
        }
        let classification =
            transfer_policy::class(accounts.get(&account).and_then(|c| c.as_deref()))?;
        if classification.is_none() && !policy.unrestricted_transfers {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-ea26742efca7",
                &[("v0", format!("{}", path.join("/")))],
            ));
        }
        if policy.selects_for_closing(classification, selected.contains(&account)) {
            balances.push((account, balance));
            if denomination != currency {
                denominations.insert(account, (denomination.clone(), quantity));
            }
        }
    }
    let evidence = Transfer {
        result_account: destination,
        currency: currency.to_string(),
        date: end.to_string(),
        balances,
        denominations,
    };
    let run: i64 = sqlx::query_scalar("INSERT INTO accounting_profit_loss_transfer_runs (period_id, schema_id, evidence, created_by, policy_snapshot) VALUES ($1, $2, $3, $4, $5) RETURNING id")
        .bind(period_id).bind(relations.schema_id()).bind(serde_json::to_value(&evidence).map_err(crate::error::internal)?).bind(actor)
        .bind(serde_json::to_value(&policy).map_err(crate::error::internal)?)
        .fetch_one(&mut **tx).await.map_err(db)?;
    let journal = post_transfer(tx, relations, run, &evidence, actor, false).await?;
    sqlx::query("UPDATE accounting_profit_loss_transfer_runs SET journal_id = $2 WHERE id = $1")
        .bind(run)
        .bind(journal)
        .execute(&mut **tx)
        .await
        .map_err(db)?;
    Ok(())
}

pub(crate) async fn reverse_on_reopen(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
    period_id: i64,
    actor: Uuid,
) -> Result<(), Status> {
    let row = sqlx::query("SELECT id, evidence FROM accounting_profit_loss_transfer_runs WHERE period_id = $1 AND reversed_at IS NULL FOR UPDATE")
        .bind(period_id).fetch_optional(&mut **tx).await.map_err(db)?;
    let Some(row) = row else {
        return Ok(());
    };
    let run: i64 = row.try_get("id").map_err(db)?;
    let evidence: Transfer = serde_json::from_value(row.try_get("evidence").map_err(db)?)
        .map_err(crate::error::internal)?;
    let journal = post_transfer(tx, relations, run, &evidence, actor, true).await?;
    sqlx::query("UPDATE accounting_profit_loss_transfer_runs SET reversal_journal_id = $2, reversed_at = CURRENT_TIMESTAMP, reversed_by = $3 WHERE id = $1")
        .bind(run).bind(journal).bind(actor).execute(&mut **tx).await.map_err(db)?;
    Ok(())
}

fn source_is_credit(
    balance: crate::column_types::money::IsoMoney,
    quantity: crate::column_types::money::IsoMoney,
) -> bool {
    if balance.is_zero() {
        quantity.is_negative()
    } else {
        balance.is_negative()
    }
}

fn source_values(
    transfer: &Transfer,
    source: i64,
    balance: Decimal,
) -> Result<
    (
        crate::column_types::money::IsoMoney,
        crate::column_types::money::IsoMoney,
    ),
    Status,
> {
    let balance = crate::column_types::money::money_from_decimal(balance, &transfer.currency)
        .map_err(Status::invalid_argument)?;
    let quantity = match transfer.denominations.get(&source) {
        Some((currency, quantity)) => {
            crate::column_types::money::money_from_decimal(*quantity, currency)
                .map_err(Status::invalid_argument)?
        }
        None => {
            crate::column_types::money::IsoMoney::from_decimal(Decimal::ZERO, balance.currency())
        }
    };
    Ok((balance, quantity))
}

fn transfer_lines(
    transfer: &Transfer,
    reverse: bool,
) -> Result<Vec<(i64, &'static str, crate::column_types::money::IsoMoney)>, Status> {
    let mut lines = Vec::new();
    for &(source, balance) in &transfer.balances {
        let (balance, quantity) = source_values(transfer, source, balance)?;
        if balance.is_zero() && quantity.is_zero() {
            continue;
        }
        let debit_source = source_is_credit(balance, quantity) != reverse;
        lines.push((
            source,
            if debit_source { "debit" } else { "credit" },
            balance.abs(),
        ));
        lines.push((
            transfer.result_account,
            if debit_source { "credit" } else { "debit" },
            balance.abs(),
        ));
    }
    Ok(lines)
}

async fn post_transfer(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
    run: i64,
    transfer: &Transfer,
    actor: Uuid,
    reverse: bool,
) -> Result<Option<i64>, Status> {
    let lines = transfer_lines(transfer, reverse)?;
    if lines.is_empty() {
        return Ok(None);
    }
    let date = super::lifecycle::parse_accounting_date(&transfer.date, "transfer date")?;
    let period =
        super::lifecycle::lookup_accounting_period(tx, relations.schema_id(), date).await?;
    let description = format!(
        "{}profit/loss transfer, run {run}",
        if reverse { "Reversal of " } else { "Annual " }
    );
    let journal: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "INSERT INTO {} (schema_id, journal_name, currency, description, accounting_period_id) VALUES ($1, $2, $3, $4, $5) RETURNING id", relations.general_ledger_storage(),
    ))).bind(relations.schema_id()).bind(format!("{}{}", if reverse { "R" } else { "P" }, &Uuid::new_v4().simple().to_string()[..9]))
        .bind(&transfer.currency).bind(&description).bind(period).fetch_one(&mut **tx).await.map_err(db)?;
    // Foreign quantities close at their recorded book values, without a new FX conversion.
    // The transfer run is the evidence for both dimensions and their exact reversal.
    let evidence_table: i64 = sqlx::query_scalar("SELECT id FROM table_definitions WHERE schema_id = $1 AND table_name = 'accounting_profit_loss_transfer_runs' AND NOT deleted")
        .bind(relations.schema_id()).fetch_one(&mut **tx).await.map_err(db)?;
    let source_balances: BTreeMap<_, _> = transfer.balances.iter().copied().collect();
    let mut ids = Vec::new();
    for (index, (account, side, amount)) in lines.into_iter().enumerate() {
        let original = transfer
            .denominations
            .get(&account)
            .map(|_| -> Result<_, Status> {
                let (balance, quantity) = source_values(
                    transfer,
                    account,
                    source_balances.get(&account).copied().unwrap_or_default(),
                )?;
                Ok(if source_is_credit(balance, quantity) {
                    -quantity
                } else {
                    quantity
                })
            })
            .transpose()?;
        let id: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {} (schema_id, journal_entry_id, line_number, account_ref, side, amount, description, original_currency, original_amount, conversion_evidence_id, conversion_table_definition_id) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11) RETURNING id", relations.journal_lines_storage(),
        ))).bind(relations.schema_id()).bind(journal).bind(i32::try_from(index + 1).map_err(|_| crate::i18n::status(tonic::Code::OutOfRange, "server-718c6afaef6f"))?)
            .bind(account).bind(side).bind(StoredMoney(amount)).bind(&description)
            .bind(original.map(|money| money.currency().iso_alpha_code)).bind(original.map(StoredMoney))
            .bind(original.map(|_| run)).bind(original.map(|_| evidence_table))
            .fetch_one(&mut **tx).await.map_err(db)?;
        ids.push(id);
    }
    crate::modules::accounting::posting::refresh_journal_totals(tx, relations, journal).await?;
    crate::modules::accounting::accounts::tracking::record_inserted_journal_lines(
        tx, relations, &ids,
    )
    .await?;
    sqlx::query(sqlx::AssertSqlSafe(format!("UPDATE {} SET closed_at = CURRENT_TIMESTAMP, closed_by = $2 WHERE id = $1 AND schema_id = $3", relations.general_ledger_storage())))
        .bind(journal).bind(actor).bind(relations.schema_id()).execute(&mut **tx).await.map_err(db)?;
    crate::modules::accounting::accounts::tracking::record_journal_closed(tx, relations, journal)
        .await?;
    crate::search::enqueue_search_index_job(
        tx,
        relations.profile_name(),
        common::search::JOURNAL_TABLE_NAME,
        journal,
        crate::search::SearchIndexOperation::Upsert,
    )
    .await
    .map_err(crate::error::internal)?;
    Ok(Some(journal))
}

pub(crate) async fn ensure_not_generated(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    journal: i64,
) -> Result<(), Status> {
    let generated: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM accounting_profit_loss_transfer_runs WHERE schema_id = $1 AND (journal_id = $2 OR reversal_journal_id = $2))")
        .bind(schema).bind(journal).fetch_one(&mut **tx).await.map_err(db)?;
    if generated {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-f9265a35eab2",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_source_clears_and_reversal_cancels_exactly() {
        for amounts in [[700, -1000], [1000, -700], [700, -700], [-50, 20], [0, 0]] {
            let transfer = Transfer {
                result_account: 99,
                currency: "EUR".into(),
                date: "2026-12-31".into(),
                balances: vec![
                    (1, Decimal::from(amounts[0])),
                    (2, Decimal::from(amounts[1])),
                ],
                denominations: BTreeMap::new(),
            };
            let mut posted = BTreeMap::<i64, Decimal>::new();
            for (account, side, amount) in transfer_lines(&transfer, false).unwrap() {
                let amount = *amount.amount();
                assert!(amount > Decimal::ZERO);
                *posted.entry(account).or_default() +=
                    if side == "debit" { amount } else { -amount };
            }
            assert_eq!(posted.values().copied().sum::<Decimal>(), Decimal::ZERO);
            for &(account, balance) in &transfer.balances {
                assert_eq!(
                    balance + posted.get(&account).copied().unwrap_or_default(),
                    Decimal::ZERO
                );
            }
            assert_eq!(
                posted.get(&99).copied().unwrap_or_default(),
                Decimal::from(amounts[0] + amounts[1])
            );
            for (account, side, amount) in transfer_lines(&transfer, true).unwrap() {
                let amount = *amount.amount();
                *posted.entry(account).or_default() +=
                    if side == "debit" { amount } else { -amount };
            }
            assert!(posted.values().all(Decimal::is_zero));
        }
    }

    #[test]
    fn direct_account_balances_do_not_count_children_twice() {
        use crate::column_types::money::money_from_decimal;
        let money = |value| money_from_decimal(Decimal::from(value), "EUR").unwrap();
        let balances = [
            (vec!["expense"], 150),
            (vec!["expense", "child"], 100),
            (vec!["expense", "child", "leaf"], 40),
        ]
        .into_iter()
        .map(|(path, amount)| super::super::CalculatedAccountBalance {
            account_segments: path.into_iter().map(str::to_string).collect(),
            opening: money(0),
            debit: money(amount),
            credit: money(0),
            closing: money(amount),
        })
        .collect::<Vec<_>>();
        let direct = direct_balances(&balances).unwrap();
        assert_eq!(direct[&vec!["expense".into()]], Decimal::from(50));
        assert_eq!(
            direct[&vec!["expense".into(), "child".into()]],
            Decimal::from(60)
        );
        assert_eq!(
            direct[&vec!["expense".into(), "child".into(), "leaf".into()]],
            Decimal::from(40)
        );
    }

    #[test]
    fn foreign_quantities_reverse_exactly_even_when_book_value_is_zero() {
        for (book, quantity) in [(4, 100), (-4, -100), (4, -100), (0, 100), (0, -100)] {
            let book = Decimal::from(book);
            let quantity = Decimal::from(quantity);
            let transfer = Transfer {
                result_account: 99,
                currency: "EUR".into(),
                date: "2026-12-31".into(),
                balances: vec![(1, book)],
                denominations: BTreeMap::from([(1, ("CZK".into(), quantity))]),
            };
            let (book_money, quantity_money) = source_values(&transfer, 1, book).unwrap();
            let original = if source_is_credit(book_money, quantity_money) {
                -quantity
            } else {
                quantity
            };
            let lines = transfer_lines(&transfer, false).unwrap();
            assert_eq!(lines.len(), 2);
            let sign = if lines[0].1 == "debit" {
                Decimal::ONE
            } else {
                -Decimal::ONE
            };
            assert_eq!(book + sign * *lines[0].2.amount(), Decimal::ZERO);
            assert_eq!(quantity + sign * original, Decimal::ZERO);
            let reversal = transfer_lines(&transfer, true).unwrap();
            assert_ne!(lines[0].1, reversal[0].1);
            assert_eq!(lines[0].2, reversal[0].2);
        }
    }

    #[test]
    fn additional_closing_accounts_require_permission_and_a_distinct_registered_source() {
        let accounts = BTreeMap::from([(1, Some("A".into())), (2, Some("P".into())), (3, None)]);
        let locked = TransferPolicy::default();
        let unlocked = TransferPolicy {
            unrestricted_transfers: true,
        };
        assert!(validate_selected_accounts(&accounts, &[1], Some(2), &locked).is_err());
        assert!(validate_selected_accounts(&accounts, &[1, 3], Some(2), &unlocked).is_ok());
        assert!(validate_selected_accounts(&accounts, &[2], Some(2), &unlocked).is_err());
        assert!(validate_selected_accounts(&accounts, &[99], Some(2), &unlocked).is_err());
    }

    #[test]
    fn destination_must_be_registered_and_outside_income_accounts() {
        let accounts = BTreeMap::from([
            (1, Some("N".into())),
            (2, Some("V".into())),
            (3, Some("P".into())),
            (4, None),
        ]);
        for id in [1, 2, 5] {
            assert!(validate_destination(&accounts, id, &TransferPolicy::default()).is_err());
        }
        for id in [3, 4] {
            assert!(validate_destination(&accounts, id, &TransferPolicy::default()).is_ok());
        }
        let policy = TransferPolicy {
            unrestricted_transfers: true,
        };
        for id in [1, 2] {
            assert!(validate_destination(&accounts, id, &policy).is_ok());
        }
        assert!(validate_destination(&accounts, 5, &policy).is_err());
    }
}
