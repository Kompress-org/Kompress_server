use common::proto::komp_ac::single_entry_accounting as api;
use jiff_sqlx::ToSqlx;
use rust_decimal::Decimal;
use sqlx::PgConnection;
use tonic::Status;
use uuid::Uuid;

use super::storage::{Operation, RequestKey};
use super::{model, obligations, statements, storage};

pub(super) async fn revalue_obligation(
    connection: &mut PgConnection,
    schema: i64,
    actor: Uuid,
    request: api::RevalueObligationRequest,
) -> Result<api::Obligation, Status> {
    let key = RequestKey::new(
        &request.request_key,
        Operation::RevalueObligation,
        &request,
        actor,
    )?;
    if let Some(id) = key.existing(connection, schema).await? {
        return storage::obligation(connection, schema, id, None).await;
    }
    let id = model::id(&request.obligation_id, "obligation")?;
    let period =
        storage::open_period(connection, schema, model::id(&request.period_id, "period")?).await?;
    let current = storage::obligation(connection, schema, id, None).await?;
    let revision = model::id(&current.revision, "revision")?;
    if model::id(&request.expected_revision, "expected revision")? != revision {
        return Err(Status::aborted(
            "The obligation changed; reload it before revaluation",
        ));
    }
    if current.currency == "EUR"
        || model::choice::<api::ObligationClass>(
            current.classification,
            "obligation classification",
        )? == api::ObligationClass::Advance
    {
        return Err(Status::invalid_argument(
            "EUR obligations and foreign-currency advances retain their recorded valuation",
        ));
    }
    if model::date(&current.issued_on, "issue date")? > period.ends_on {
        return Err(Status::invalid_argument(
            "The obligation did not exist at this period's closing date",
        ));
    }
    let outstanding = model::currency_amount(&current.outstanding, &current.currency)?;
    if outstanding.is_zero() && model::eur(&current.outstanding_eur)?.is_zero() {
        return Err(Status::failed_precondition(
            "A fully settled obligation does not need revaluation",
        ));
    }
    let rate = model::decimal(&request.exchange_rate, "closing exchange rate")?;
    let evidence = model::text(
        &request.exchange_rate_evidence,
        "closing-rate evidence",
        true,
        4096,
    )?;
    let document = model::text(&request.document_number, "valuation document", true, 256)?;
    let delta = model::add(
        model::converted(outstanding, rate)?,
        -model::eur(&current.outstanding_eur)?,
    )?;
    let revision = revision
        .checked_add(1)
        .ok_or_else(|| Status::out_of_range("Obligation revision exhausted"))?;
    sqlx::query(
        "INSERT INTO single_entry_obligation_valuations
             (schema_id, obligation_id, period_id, effective_on, obligation_revision, outstanding, value_change_eur,
              exchange_rate, exchange_rate_evidence, document_number, created_by)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
    ).bind(schema).bind(id).bind(period.id).bind(period.ends_on.to_sqlx()).bind(revision).bind(outstanding).bind(delta)
        .bind(rate).bind(evidence).bind(document).bind(actor).execute(&mut *connection).await.map_err(crate::error::internal)?;
    sqlx::query(
        "UPDATE single_entry_obligations SET revision = $3 WHERE schema_id = $1 AND id = $2",
    )
    .bind(schema)
    .bind(id)
    .bind(revision)
    .execute(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    obligations::record_revision(connection, schema, id, actor).await?;
    key.complete(connection, schema, id).await?;
    storage::obligation(connection, schema, id, None).await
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

/// The closing work of a period (§ 8(4) of the decree and the inventory count).
/// Blocking checks prevent closing; the others point at items to review.
pub(super) async fn checklist(
    connection: &mut PgConnection,
    schema: i64,
    period_id: i64,
) -> Result<api::ClosingChecklist, Status> {
    use api::ClosingCheckKind as Kind;
    let period = storage::period(connection, schema, period_id).await?;
    let stale_cash: Vec<String> = sqlx::query_scalar(
        "SELECT account.name FROM single_entry_cash_accounts account
         LEFT JOIN LATERAL (SELECT entry.kind, entry.period_id FROM single_entry_journal entry
             WHERE entry.schema_id = account.schema_id AND entry.cash_account_id = account.id ORDER BY entry.id DESC LIMIT 1) latest ON TRUE
         WHERE account.schema_id = $1 AND account.currency <> 'EUR' AND latest.kind IS NOT NULL
           AND (latest.kind <> 'currency_revaluation' OR latest.period_id <> $2)
         ORDER BY account.name",
    ).bind(schema).bind(period.id).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
    let stale_debt: Vec<String> = sqlx::query_scalar(
        "SELECT obligation.document_number FROM single_entry_obligations obligation
         LEFT JOIN LATERAL (SELECT SUM(entry.obligation_amount) AS paid, SUM(entry.obligation_amount_eur) AS paid_eur FROM single_entry_journal entry
             WHERE entry.schema_id = obligation.schema_id AND entry.obligation_id = obligation.id) payments ON TRUE
         LEFT JOIN LATERAL (SELECT valuation.period_id, valuation.obligation_revision FROM single_entry_obligation_valuations valuation
             WHERE valuation.schema_id = obligation.schema_id AND valuation.obligation_id = obligation.id ORDER BY valuation.id DESC LIMIT 1) latest ON TRUE
         LEFT JOIN LATERAL (SELECT SUM(valuation.value_change_eur) AS change_eur FROM single_entry_obligation_valuations valuation
             WHERE valuation.schema_id = obligation.schema_id AND valuation.obligation_id = obligation.id) valuations ON TRUE
         WHERE obligation.schema_id = $1 AND obligation.currency <> 'EUR' AND obligation.classification <> 'advance'
           AND (obligation.amount <> COALESCE(payments.paid, 0)
                OR obligation.amount_eur + COALESCE(valuations.change_eur, 0) <> COALESCE(payments.paid_eur, 0))
           AND (latest.period_id IS DISTINCT FROM $2 OR latest.obligation_revision IS DISTINCT FROM obligation.revision)
         ORDER BY obligation.document_number",
    ).bind(schema).bind(period.id).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
    let workspace = super::books::workspace(connection, schema, &period.id.to_string()).await?;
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
                    || model::eur(&line.counted_value_eur)? != value
                {
                    disagreeing.push(label);
                }
            }
        }
    }
    let transit: Vec<String> = sqlx::query_scalar(
        "SELECT entry.transfer_reference FROM single_entry_journal entry
         LEFT JOIN single_entry_journal original ON original.schema_id = entry.schema_id AND original.id = entry.reverses_entry_id
         WHERE entry.schema_id = $1 AND entry.booked_on <= $2
           AND (entry.kind IN ('transfer_out', 'transfer_in', 'opening_transfer', 'transfer_adjustment') OR original.kind IN ('transfer_out', 'transfer_in', 'opening_transfer', 'transfer_adjustment'))
         GROUP BY entry.transfer_reference
         HAVING SUM(CASE WHEN entry.kind IN ('opening_transfer', 'transfer_adjustment') OR original.kind IN ('opening_transfer', 'transfer_adjustment') THEN entry.amount_eur ELSE -entry.amount_eur END) <> 0
         ORDER BY entry.transfer_reference",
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
    // § 6(4), § 18(3): income from a found or funded asset accompanies its
    // depreciation for the whole depreciation period.
    let discontinued: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT item.name FROM single_entry_register_movements movement
         JOIN single_entry_register_items item ON item.schema_id = movement.schema_id AND item.id = movement.item_id
         WHERE movement.schema_id = $1 AND movement.period_id = $2 AND movement.kind = 'depreciation'
           AND movement.closing_case IS DISTINCT FROM 'found_asset_depreciation' AND movement.closing_case IS DISTINCT FROM 'funded_asset_depreciation'
           AND EXISTS (SELECT 1 FROM single_entry_register_movements earlier WHERE earlier.schema_id = movement.schema_id AND earlier.item_id = movement.item_id
               AND earlier.effective_on < $3 AND earlier.closing_case IN ('found_asset_depreciation', 'funded_asset_depreciation'))
         ORDER BY item.name",
    ).bind(schema).bind(period.id).bind(period.starts_on.to_sqlx()).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
    Ok(api::ClosingChecklist {
        checks: vec![
            check(Kind::ForeignCashRevalued, true, stale_cash),
            check(Kind::ForeignObligationsRevalued, true, stale_debt),
            check(Kind::InventoryCounted, true, uncounted),
            check(Kind::InventoryAgrees, true, disagreeing),
            check(Kind::TransitCleared, false, transit),
            check(Kind::OverdueReceivables, false, overdue),
            check(Kind::FundedDepreciationContinues, false, discontinued),
        ],
    })
}

fn require_checklist(checklist: &api::ClosingChecklist) -> Result<(), Status> {
    use api::ClosingCheckKind as Kind;
    let Some(failed) = checklist.checks.iter().find(|check| check.blocking && !check.passed) else {
        return Ok(());
    };
    Err(Status::failed_precondition(match Kind::try_from(failed.kind).unwrap_or(Kind::Unspecified) {
        Kind::ForeignCashRevalued => "Record the closing-rate valuation of every foreign cash and bank account after its last movement, including a zero-difference valuation",
        Kind::ForeignObligationsRevalued => "Revalue outstanding foreign receivables and payables at the closing rate after their latest change",
        Kind::InventoryCounted => "Record an inventory count that covers every register item with a balance",
        Kind::InventoryAgrees => "Settle the inventory differences with register movements so the books agree with the count",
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
        use api::ClosingCheckKind as Kind;
        let warning = check(Kind::OverdueReceivables, false, vec!["F-1".into()]);
        assert!(require_checklist(&api::ClosingChecklist { checks: vec![warning.clone()] }).is_ok());
        let missing = check(Kind::InventoryCounted, true, vec!["Goods".into()]);
        assert!(require_checklist(&api::ClosingChecklist { checks: vec![warning, missing] }).is_err());
        assert!(check(Kind::InventoryAgrees, true, Vec::new()).passed);
    }

    #[test]
    fn closing_requires_the_exact_nonempty_preview() {
        assert!(preview_matches("", "").is_err());
        assert!(preview_matches("before-correction", "after-correction").is_err());
        assert!(preview_matches("reviewed", "reviewed").is_ok());
    }
}
