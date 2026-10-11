use common::proto::komp_ac::single_entry_accounting as api;
use jiff_sqlx::ToSqlx;
use rust_decimal::Decimal;
use sqlx::PgConnection;
use tonic::Status;
use uuid::Uuid;

use super::journal::{self, Header};
use super::posting::{Flow, Kind, Line, Plan, Target};
use super::storage::{Operation, RequestKey};
use super::{model, statements, storage};
use crate::column_types::stored_decimal::StoredDecimal;

/// Values a foreign cash account or obligation at the closing rate on the
/// period's closing date (§ 8(4) of the decree). An exchange difference on
/// cash goes to the requested income category for a gain or expense category
/// for a loss; a receivable or payable changes its EUR value only. A zero
/// difference is recorded too.
pub(super) async fn revalue(
    connection: &mut PgConnection,
    schema: i64,
    actor: Uuid,
    request: api::RevalueRequest,
) -> Result<api::Posting, Status> {
    let key = RequestKey::new(&request.request_key, Operation::Revalue, &request, actor)?;
    if let Some(id) = key.existing(connection, schema).await? {
        return storage::posting(connection, schema, id).await;
    }
    let period =
        storage::open_period(connection, schema, model::id(&request.period_id, "period")?).await?;
    let id = match model::choice(request.target, "valued item")? {
        api::LineTarget::CashAccount => model::id(&request.item_id, "cash account")?,
        api::LineTarget::Obligation => model::id(&request.item_id, "obligation")?,
        _ => {
            return Err(Status::invalid_argument(
                "Only a foreign cash account or obligation is valued at the closing rate",
            ));
        }
    };
    let (target, currency, balance, balance_eur) = if request.target == api::LineTarget::CashAccount as i32 {
        let account = storage::cash_account(connection, schema, id, Some(period.ends_on)).await?;
        let balance = model::decimal(&account.balance, "account balance")?;
        (Target::Cash(id), account.currency, balance, model::eur(&account.balance_eur)?)
    } else {
        let obligation = storage::obligation(connection, schema, id, Some(period.ends_on)).await?;
        if model::choice::<api::ObligationClass>(obligation.classification, "obligation classification")?
            == api::ObligationClass::Advance
        {
            return Err(Status::invalid_argument(
                "Foreign-currency advances retain their recorded valuation",
            ));
        }
        let balance = model::decimal(&obligation.outstanding, "outstanding amount")?;
        let balance_eur = model::eur(&obligation.outstanding_eur)?;
        if balance.is_zero() && balance_eur.is_zero() {
            return Err(Status::failed_precondition(
                "A fully settled obligation does not need revaluation",
            ));
        }
        (Target::Obligation(id), obligation.currency, balance, balance_eur)
    };
    if currency == "EUR" {
        return Err(Status::invalid_argument(
            "EUR items retain their recorded value",
        ));
    }
    let rate = model::decimal(&request.exchange_rate, "closing exchange rate")?;
    let evidence = model::text(&request.exchange_rate_evidence, "closing-rate evidence", true, 4096)?;
    let document = model::text(&request.document_number, "valuation document", true, 256)?;
    let description = model::text(&request.description, "description", true, 4096)?;
    let difference = model::money(model::subtract(model::converted(balance, &currency, rate)?, balance_eur)?, "EUR")?;
    let mut lines = vec![Line::new(target.clone(), *difference.amount())?.with_foreign(&currency, Decimal::ZERO)?];
    if matches!(target, Target::Cash(_)) && !difference.is_zero() {
        let (value, flow) = if difference.is_positive() {
            (&request.gain_category_id, Flow::Income)
        } else {
            (&request.loss_category_id, Flow::Expense)
        };
        let id = model::id(value, "exchange difference category")?;
        let category = storage::category(connection, schema, id).await?;
        if category.archived || Flow::from_api(model::choice(category.kind, "category kind")?)? != flow {
            return Err(Status::invalid_argument(
                "Select a current income category for an exchange gain and an expense category for a loss",
            ));
        }
        lines.push(Line::new(Target::Category(id, flow), *difference.abs().amount())?);
    } else if !request.gain_category_id.is_empty() || !request.loss_category_id.is_empty() {
        model::optional_id(&request.gain_category_id, "exchange gain category")?;
        model::optional_id(&request.loss_category_id, "exchange loss category")?;
    }
    let posting = Plan::new(lines).validate(Kind::Revaluation)?;
    let header = Header {
        period_id: period.id,
        booked_on: period.ends_on,
        document_number: document,
        description,
        kind: Kind::Revaluation,
        exchange_rate: Some(rate),
        exchange_rate_evidence: evidence,
        reverses: None,
        closes: None,
    };
    let id = journal::insert(connection, schema, actor, &header, &posting, None).await?;
    key.complete(connection, schema, id).await?;
    storage::posting(connection, schema, id).await
}

fn preview_matches(expected: &str, current: &str) -> Result<(), Status> {
    if expected.is_empty() || expected != current {
        return Err(Status::aborted(
            "The books changed after the statement preview; review a fresh preview before closing",
        ));
    }
    Ok(())
}

fn check(kind: api::ClosingCheckKind, blocking: bool, items: Vec<String>) -> api::ClosingCheck {
    api::ClosingCheck { kind: kind as i32, blocking, passed: items.is_empty(), items }
}

/// Whether a foreign item's closing balance carries the EUR value of its
/// latest valuation in the period that is unreversed on the closing date, so
/// a later period's correction leaves the reviewed period's result unchanged. An item with nothing left in
/// either currency needs no valuation.
async fn valued(
    connection: &mut PgConnection,
    schema: i64,
    period: i64,
    ends_on: jiff::civil::Date,
    column: &'static str,
    id: i64,
    balance: &str,
    balance_eur: &str,
    currency: &str,
) -> Result<bool, Status> {
    let balance = model::decimal(balance, "closing balance")?;
    let balance_eur = model::eur(balance_eur)?;
    if balance.is_zero() && balance_eur.is_zero() {
        return Ok(true);
    }
    let rate: Option<StoredDecimal> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT posting.exchange_rate FROM single_entry_postings posting
         WHERE posting.schema_id = $1 AND posting.period_id = $2 AND posting.kind = 'revaluation'
           AND EXISTS (SELECT 1 FROM single_entry_posting_lines line WHERE line.schema_id = posting.schema_id AND line.posting_id = posting.id AND line.{column} = $3)
           AND NOT EXISTS (SELECT 1 FROM single_entry_postings reversal WHERE reversal.schema_id = posting.schema_id AND reversal.reverses_posting_id = posting.id AND reversal.booked_on <= $4)
         ORDER BY posting.id DESC LIMIT 1",
    )))
    .bind(schema).bind(period).bind(id).bind(ends_on.to_sqlx()).fetch_optional(connection).await.map_err(crate::error::internal)?;
    match rate {
        Some(rate) => model::money(model::converted(balance, currency, rate.0)?, "EUR")?
            .eq(&model::money(balance_eur, "EUR")?).map_err(Status::out_of_range),
        None => Ok(false),
    }
}

/// The closing work of a period (§ 8(4) of the decree and the inventory count).
/// Blocking checks prevent closing; the others point at items to review.
pub(super) async fn checklist(
    connection: &mut PgConnection,
    schema: i64,
    period_id: i64,
) -> Result<api::ClosingChecklist, Status> {
    use api::ClosingCheckKind as Check;
    let period = storage::period(connection, schema, period_id).await?;
    let workspace = super::books::workspace(connection, schema, &period.id.to_string()).await?;
    // A foreign item is valued when its EUR value on the closing date is its
    // currency balance at the rate of the period's latest unreversed
    // valuation, so a movement recorded after the valuation makes it stale.
    let mut stale_cash = Vec::new();
    for account in &workspace.cash_accounts {
        if account.currency == "EUR" { continue; }
        let id = model::id(&account.id, "cash account")?;
        if !valued(connection, schema, period.id, period.ends_on, "cash_account_id", id, &account.balance, &account.balance_eur, &account.currency).await? {
            stale_cash.push(account.name.clone());
        }
    }
    let mut stale_debt = Vec::new();
    for obligation in &workspace.obligations {
        if obligation.currency == "EUR"
            || model::choice::<api::ObligationClass>(obligation.classification, "obligation classification")? == api::ObligationClass::Advance
        {
            continue;
        }
        let id = model::id(&obligation.id, "obligation")?;
        if !valued(connection, schema, period.id, period.ends_on, "obligation_id", id, &obligation.outstanding, &obligation.outstanding_eur, &obligation.currency).await? {
            stale_debt.push(obligation.document_number.clone());
        }
    }
    let latest = workspace.inventory_counts.last();
    let mut uncounted = Vec::new();
    let mut disagreeing = Vec::new();
    for item in &workspace.register_items {
        let quantity = model::decimal(&item.quantity, "register quantity")?;
        let value = model::eur(&item.value_eur)?;
        let line = latest.and_then(|count| count.lines.iter().find(|line| line.item_id == item.id));
        let label = format!("{} {}", item.reference, item.name).trim().to_string();
        match line {
            None if !quantity.is_zero() || !value.is_zero() => uncounted.push(label),
            None => {}
            Some(line) => {
                if model::decimal(&line.counted_quantity, "counted quantity")? != quantity
                    || !model::money(model::eur(&line.counted_value_eur)?, "EUR")?
                        .eq(&model::money(value, "EUR")?).map_err(Status::out_of_range)?
                {
                    disagreeing.push(label);
                }
            }
        }
    }
    let transit: Vec<String> = sqlx::query_scalar(
        "SELECT line.transfer_reference FROM single_entry_posting_lines line
         JOIN single_entry_postings posting ON posting.schema_id = line.schema_id AND posting.id = line.posting_id
         WHERE line.schema_id = $1 AND line.transfer_reference IS NOT NULL AND posting.booked_on <= $2
         GROUP BY line.transfer_reference HAVING SUM(line.amount_eur) <> 0
         ORDER BY line.transfer_reference",
    ).bind(schema).bind(period.ends_on.to_sqlx()).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
    let mut overdue = Vec::new();
    for obligation in &workspace.obligations {
        if model::choice::<api::ObligationKind>(obligation.kind, "obligation kind")? == api::ObligationKind::Receivable
            && !obligation.due_on.is_empty()
            && model::date(&obligation.due_on, "due date")? < period.ends_on
            && !model::decimal(&obligation.outstanding, "outstanding amount")?.is_zero()
        {
            overdue.push(format!("{} {}", obligation.document_number, obligation.counterparty));
        }
    }
    Ok(api::ClosingChecklist {
        checks: vec![
            check(Check::ForeignCashRevalued, true, stale_cash),
            check(Check::ForeignObligationsRevalued, true, stale_debt),
            check(Check::InventoryCounted, true, uncounted),
            check(Check::InventoryAgrees, true, disagreeing),
            check(Check::TransitCleared, false, transit),
            check(Check::OverdueReceivables, false, overdue),
        ],
    })
}

fn require_checklist(checklist: &api::ClosingChecklist) -> Result<(), Status> {
    use api::ClosingCheckKind as Check;
    let Some(failed) = checklist.checks.iter().find(|check| check.blocking && !check.passed) else {
        return Ok(());
    };
    Err(Status::failed_precondition(match Check::try_from(failed.kind).unwrap_or(Check::Unspecified) {
        Check::ForeignCashRevalued => "Record the closing-rate valuation of every foreign cash and bank account after its last movement, including a zero-difference valuation",
        Check::ForeignObligationsRevalued => "Revalue outstanding foreign receivables and payables at the closing rate after their latest change",
        Check::InventoryCounted => "Record an inventory count that covers every register item with a balance",
        Check::InventoryAgrees => "Settle the inventory differences with postings so the books agree with the count",
        _ => "Complete the closing checklist",
    }))
}

pub(super) async fn close(
    connection: &mut PgConnection,
    schema: i64,
    actor: Uuid,
    request: api::ClosePeriodRequest,
) -> Result<api::Statements, Status> {
    let period =
        storage::period(connection, schema, model::id(&request.period_id, "period")?).await?;
    if period.state == api::PeriodState::Closed {
        let original: Option<String> = sqlx::query_scalar("SELECT statement_fingerprint FROM single_entry_periods WHERE schema_id = $1 AND id = $2")
            .bind(schema).bind(period.id).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
        preview_matches(
            &request.expected_fingerprint,
            original.as_deref().unwrap_or_default(),
        )?;
        return statements::preview(connection, schema, period.id).await;
    }
    require_checklist(&checklist(connection, schema, period.id).await?)?;
    let mut result = statements::preview(connection, schema, period.id).await?;
    preview_matches(&request.expected_fingerprint, &result.fingerprint)?;
    let closed_at: jiff_sqlx::Timestamp = sqlx::query_scalar("SELECT CURRENT_TIMESTAMP")
        .fetch_one(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
    let closed_at = closed_at.to_jiff();
    result.r#final = true;
    result.generated_at = closed_at.to_string();
    let result_period = result
        .period
        .as_mut()
        .ok_or_else(|| Status::data_loss("The statement has no accounting period"))?;
    result_period.state = api::PeriodState::Closed as i32;
    result_period.closed_at = closed_at.to_string();
    sqlx::query("UPDATE single_entry_periods SET state = 'closed', closed_at = $3, closed_by = $4, statements = $5, statement_fingerprint = $6 WHERE schema_id = $1 AND id = $2")
        .bind(schema).bind(period.id).bind(closed_at.to_sqlx()).bind(actor).bind(serde_json::to_value(&result).map_err(crate::error::internal)?)
        .bind(&request.expected_fingerprint).execute(connection).await.map_err(crate::error::internal)?;
    Ok(result)
}

pub(super) async fn reopen(
    connection: &mut PgConnection,
    schema: i64,
    actor: Uuid,
    request: api::ReopenPeriodRequest,
) -> Result<api::Period, Status> {
    require_reopening(super::books::settings(connection, schema).await?.allow_reopening)?;
    let id = model::id(&request.period_id, "period")?;
    let period = storage::period(connection, schema, id).await?;
    if period.state != api::PeriodState::Closed {
        return Err(Status::failed_precondition("Only a closed period can be reopened"));
    }
    let reason = model::text(&request.reason, "reason for reopening", true, 4096)?;
    let later: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM single_entry_periods WHERE schema_id = $1 AND starts_on > $2)")
        .bind(schema).bind(period.starts_on.to_sqlx()).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
    if later {
        return Err(Status::failed_precondition("A subsequent period exists; use a dated correction in the open period"));
    }
    let fingerprint: String = sqlx::query_scalar("SELECT statement_fingerprint FROM single_entry_periods WHERE schema_id = $1 AND id = $2")
        .bind(schema).bind(id).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
    preview_matches(&request.expected_fingerprint, &fingerprint)?;
    sqlx::query("INSERT INTO single_entry_period_history (schema_id, period_id, statements, statement_fingerprint, reason, reopened_by)
        SELECT schema_id, id, statements, statement_fingerprint, $3, $4 FROM single_entry_periods WHERE schema_id = $1 AND id = $2")
        .bind(schema).bind(id).bind(reason).bind(actor).execute(&mut *connection).await.map_err(crate::error::internal)?;
    sqlx::query("UPDATE single_entry_periods SET state = 'open', closed_at = NULL, closed_by = NULL, statements = NULL, statement_fingerprint = NULL WHERE schema_id = $1 AND id = $2")
        .bind(schema).bind(id).execute(&mut *connection).await.map_err(crate::error::internal)?;
    storage::periods(connection, schema).await?.into_iter().find(|value| value.id == request.period_id)
        .ok_or_else(|| Status::not_found("Period not found"))
}

fn require_reopening(allowed: bool) -> Result<(), Status> {
    if !allowed {
        return Err(Status::failed_precondition("Reopening closed periods is disabled in accounting settings; record a correction in an open period"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reopening_requires_the_configured_permission() {
        assert_eq!(require_reopening(false).unwrap_err().code(), tonic::Code::FailedPrecondition);
        assert!(require_reopening(true).is_ok());
    }

    #[test]
    fn only_blocking_checks_prevent_closing() {
        use api::ClosingCheckKind as Check;
        let warning = check(Check::OverdueReceivables, false, vec!["F-1".into()]);
        assert!(require_checklist(&api::ClosingChecklist { checks: vec![warning.clone()] }).is_ok());
        let missing = check(Check::InventoryCounted, true, vec!["Goods".into()]);
        assert!(require_checklist(&api::ClosingChecklist { checks: vec![warning, missing] }).is_err());
        assert!(check(Check::InventoryAgrees, true, Vec::new()).passed);
    }

    #[test]
    fn closing_requires_the_exact_nonempty_preview() {
        assert!(preview_matches("", "").is_err());
        assert!(preview_matches("before-correction", "after-correction").is_err());
        assert!(preview_matches("reviewed", "reviewed").is_ok());
    }
}
