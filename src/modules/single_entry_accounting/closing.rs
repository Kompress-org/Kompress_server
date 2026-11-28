use crate::column_types::money as amounts;
use common::proto::komp_ac::single_entry_accounting as api;
use jiff_sqlx::ToSqlx;
use rust_decimal::Decimal;
use sqlx::{PgConnection, Postgres, Row, Transaction};
use tonic::Status;
use uuid::Uuid;

use super::journal::{self, Conversion, Header};
use super::posting::{Flow, Kind, Line, Plan, Target};
use super::storage::{Operation, RequestKey};
use super::{model, statements, storage};
use crate::column_types::money::{IsoMoney, format_decimal};

/// The revaluation rule of a foreign cash account or of an obligation's class.
fn rule_for<'a>(
    rules: &'a [api::RevaluationRule],
    target: &Target,
    class_id: &str,
) -> Option<&'a api::RevaluationRule> {
    rules.iter().find(|rule| match target {
        Target::Cash(id) => rule.cash_account_id == id.to_string(),
        _ => !class_id.is_empty() && rule.class_id == class_id,
    })
}

/// Whether the rule leaves the item at its recorded valuation.
fn not_revalued(rule: Option<&api::RevaluationRule>) -> bool {
    rule.is_some_and(|rule| rule.mode == api::RevaluationMode::NotApplicable as i32)
}

/// The closing rate and its evidence. A manual rule, or none, takes the
/// entered rate; an automatic rule asks the profile's exchange-rate provider.
async fn closing_rate(
    tx: &mut Transaction<'_, Postgres>,
    profile: &str,
    schema: i64,
    period_id: i64,
    actor: Uuid,
    rule: Option<&api::RevaluationRule>,
    request: &api::RevalueRequest,
    accounting: &str,
    balance: IsoMoney,
    ends_on: jiff::civil::Date,
) -> Result<(IsoMoney, Option<Decimal>, String, Option<Conversion>), Status> {
    let currency = balance.currency().iso_alpha_code;
    let Some(rule) = rule.filter(|rule| rule.mode == api::RevaluationMode::Automatic as i32) else {
        let rate = model::decimal(&request.exchange_rate, "closing exchange rate")?;
        let evidence = model::text(
            &request.exchange_rate_evidence,
            "closing-rate evidence",
            true,
            4096,
        )?;
        return Ok((model::converted(balance, accounting, rate)?, Some(rate), evidence, None));
    };
    if !request.exchange_rate.is_empty() || !request.exchange_rate_evidence.is_empty() {
        return Err(Status::invalid_argument(
            "An automatically valued item takes its closing rate from the rate source",
        ));
    }
    use crate::currency_conversion::{
        ClosingRatePolicy, ConversionContext, ConversionPurpose, ConversionRequest, ConversionTarget,
    };
    let policy = match model::choice::<api::RatePolicy>(rule.rate_policy, "rate policy")? {
        api::RatePolicy::Published => ClosingRatePolicy::Published,
        api::RatePolicy::Saved => ClosingRatePolicy::Saved,
        api::RatePolicy::Unspecified => {
            return Err(Status::failed_precondition(
                "The revaluation rule selects no rate policy",
            ));
        }
    };
    // The provider's quote supplies the closing rate; the engine values the
    // balance with it as it values an entered rate.
    let original = balance.abs();
    let receipt = crate::currency_conversion::convert(
        tx,
        &ConversionRequest {
            profile_name: profile.to_string(),
            original,
            target_currency: crate::column_types::money::require_iso_currency_code(accounting)
                .map_err(Status::invalid_argument)?,
            basis_date: ends_on,
            rounding: common::proto::komp_ac::table_definition::MoneyRounding::HalfUp,
            purpose: ConversionPurpose::ClosingValuation {
                policy,
                source_id: (!rule.rate_source.is_empty()).then(|| rule.rate_source.clone()),
                reason: format!("Single-entry closing valuation of {currency}"),
            },
            options: None,
        },
        ConversionContext {
            actor,
            target: ConversionTarget::Operation {
                name: "single_entry_revaluation".to_owned(),
                reference: format!("{schema}/{period_id}/{}", request.request_key),
            },
        },
    )
    .await?;
    let conversion = receipt.conversion;
    let (Some(accounting_units), Some(units)) = (
        conversion.details.target_units,
        conversion.details.source_units,
    ) else {
        return Err(Status::failed_precondition(
            "The rate source did not state the closing rate",
        ));
    };
    let rate = accounting_units.checked_div(units);
    let evidence = serde_json::json!({
        "module_id": conversion.module_id,
        "source_id": conversion.details.source_id,
        "rate_date": conversion.details.rate_date.map(|date| date.to_string()),
        "accounting_currency": accounting,
        "accounting_units": format_decimal(&accounting_units),
        "currency_units": format_decimal(&units),
        "evidence": conversion.details.evidence,
    })
    .to_string();
    let value = if balance.is_negative() {
        -conversion.converted
    } else {
        conversion.converted
    };
    Ok((value, rate, evidence, Some(Conversion {
        evidence_id: receipt.evidence_id,
        table_definition_id: receipt.table_definition_id,
    })))
}

/// Values a foreign cash account or obligation at the closing rate on the
/// period's closing date (§ 8(4) of the decree) under its revaluation rule.
/// An exchange difference on cash goes to the rule's income category for a
/// gain or expense category for a loss; a receivable or payable changes its
/// accounting value only. A zero difference is recorded too.
pub(super) async fn revalue(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    actor: Uuid,
    request: api::RevalueRequest,
) -> Result<api::Posting, Status> {
    let key = RequestKey::new(&request.request_key, Operation::Revalue, &request, actor)?;
    if let Some(id) = key.existing(&mut **tx, schema).await? {
        return storage::posting(&mut **tx, schema, id).await;
    }
    let period =
        storage::open_period(&mut **tx, schema, model::id(&request.period_id, "period")?).await?;
    let id = match model::choice(request.target, "valued item")? {
        api::LineTarget::CashAccount => model::id(&request.item_id, "cash account")?,
        api::LineTarget::Obligation => model::id(&request.item_id, "obligation")?,
        _ => {
            return Err(Status::invalid_argument(
                "Only a foreign cash account or obligation is valued at the closing rate",
            ));
        }
    };
    let accounting = storage::accounting_currency(&mut **tx, schema).await?;
    let (target, balance, balance_accounting, class_id) = if request.target
        == api::LineTarget::CashAccount as i32
    {
        let account = storage::cash_account(&mut **tx, schema, id, Some(period.ends_on)).await?;
        (
            Target::Cash(id),
            amounts::read_money_proto_in(account.balance.as_ref(), &account.currency)?,
            amounts::read_money_proto_in(account.balance_accounting.as_ref(), &accounting)?,
            String::new(),
        )
    } else {
        let obligation = storage::obligation(&mut **tx, schema, id, Some(period.ends_on)).await?;
        let balance = amounts::read_money_proto_in(obligation.outstanding.as_ref(), &obligation.currency)?;
        let balance_accounting = amounts::read_money_proto_in(obligation.outstanding_accounting.as_ref(), &accounting)?;
        if balance.is_zero() && balance_accounting.is_zero() {
            return Err(Status::failed_precondition(
                "A fully settled obligation does not need revaluation",
            ));
        }
        (
            Target::Obligation(id),
            balance,
            balance_accounting,
            obligation.class_id,
        )
    };
    if balance.currency().iso_alpha_code == accounting {
        return Err(Status::invalid_argument(
            "Items in the accounting currency retain their recorded value",
        ));
    }
    let rules = storage::revaluation_rules(&mut **tx, schema).await?;
    let rule = rule_for(&rules, &target, &class_id);
    if not_revalued(rule) {
        return Err(Status::failed_precondition(format!(
            "This item retains its recorded valuation: {}",
            rule.map(|rule| rule.reason.as_str()).unwrap_or_default(),
        )));
    }
    let profile: String = crate::catalog::repo::profiles::name_by_id(&mut **tx, schema)
        .await
        .and_then(crate::catalog::repo::required)
        .map_err(crate::error::internal)?;
    let (value, rate, evidence, conversion) = closing_rate(
        tx,
        &profile,
        schema,
        period.id,
        actor,
        rule,
        &request,
        &accounting,
        balance,
        period.ends_on,
    )
    .await?;
    let document = model::text(&request.document_number, "valuation document", true, 256)?;
    let description = model::text(&request.description, "description", true, 4096)?;
    let difference = amounts::subtract(value, balance_accounting)?;
    let mut lines = vec![
        Line::new(target.clone(), difference)?
            .with_foreign(IsoMoney::from_decimal(Decimal::ZERO, balance.currency()))?,
    ];
    if matches!(target, Target::Cash(_)) && !difference.is_zero() {
        let (value, flow) = match rule {
            Some(rule) if difference.is_positive() => (&rule.gain_category_id, Flow::Income),
            Some(rule) => (&rule.loss_category_id, Flow::Expense),
            None => {
                return Err(Status::failed_precondition(
                    "Set the exchange gain and loss categories in this account's revaluation rule",
                ));
            }
        };
        let id = model::id(value, "exchange difference category")?;
        let category = storage::category(&mut **tx, schema, id).await?;
        if category.archived
            || Flow::from_api(model::choice(category.kind, "category kind")?)? != flow
        {
            return Err(Status::failed_precondition(
                "The revaluation rule needs a current income category for an exchange gain and an expense category for a loss",
            ));
        }
        lines.push(Line::new(Target::Category(id, flow), difference.abs())?);
    }
    let posting = Plan::new(lines).validate(Kind::Revaluation)?;
    let header = Header {
        period_id: period.id,
        booked_on: period.ends_on,
        document_number: document,
        description,
        kind: Kind::Revaluation,
        exchange_rate: rate,
        exchange_rate_evidence: evidence,
        conversion,
        reverses: None,
        corrects: None,
        closes: None,
    };
    let id = journal::insert(&mut **tx, schema, actor, &header, &posting, None).await?;
    key.complete(&mut **tx, schema, id).await?;
    storage::posting(&mut **tx, schema, id).await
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
    api::ClosingCheck {
        kind: kind as i32,
        blocking,
        passed: items.is_empty(),
        items,
    }
}

/// Whether a foreign item's closing balance carries the accounting value of its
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
    balance: Option<&common::proto::komp_ac::common::Money>,
    balance_accounting: Option<&common::proto::komp_ac::common::Money>,
    currency: &str,
    accounting: &str,
) -> Result<bool, Status> {
    let balance = amounts::read_money_proto_in(balance, currency)?;
    let balance_accounting = amounts::read_money_proto_in(balance_accounting, accounting)?;
    if balance.is_zero() && balance_accounting.is_zero() {
        return Ok(true);
    }
    let valuation = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT posting.exchange_rate, posting.exchange_rate_evidence FROM se_postings posting
         WHERE posting.schema_id = $1 AND posting.period_id = $2 AND posting.kind = 'revaluation'
           AND EXISTS (SELECT 1 FROM se_posting_lines line WHERE line.schema_id = posting.schema_id AND line.posting_id = posting.id AND line.{column} = $3)
           AND NOT EXISTS (SELECT 1 FROM se_postings reversal WHERE reversal.schema_id = posting.schema_id AND reversal.reverses_posting_id = posting.id AND reversal.booked_on <= $4)
         ORDER BY posting.id DESC LIMIT 1",
    )))
    .bind(schema).bind(period).bind(id).bind(ends_on.to_sqlx()).fetch_optional(connection).await.map_err(crate::error::internal)?;
    let Some(valuation) = valuation else {
        return Ok(false);
    };
    let rate = crate::column_types::stored_decimal::read_optional(&valuation, "exchange_rate")
        .map_err(crate::error::internal)?;
    let evidence: String = valuation
        .try_get("exchange_rate_evidence")
        .map_err(crate::error::internal)?;
    amounts::same(
        &stored_closing_value(balance, accounting, rate, &evidence)?,
        &balance_accounting,
    )
}

fn stored_closing_value(
    original: IsoMoney,
    accounting: &str,
    rate: Option<Decimal>,
    evidence: &str,
) -> Result<IsoMoney, Status> {
    if let Some(rate) = rate {
        return model::converted(original, accounting, rate);
    }
    #[derive(serde::Deserialize)]
    struct QuoteUnits {
        accounting_units: String,
        currency_units: String,
    }
    let units: QuoteUnits = serde_json::from_str(evidence).map_err(crate::error::data_loss)?;
    let target = crate::column_types::money::require_iso_currency_code(accounting)
        .map_err(Status::invalid_argument)?;
    let accounting_units =
        model::decimal(&units.accounting_units, "stored accounting quote units")?;
    let currency_units =
        model::decimal(&units.currency_units, "stored foreign quote units")?;
    if accounting_units <= rust_decimal::Decimal::ZERO || currency_units <= rust_decimal::Decimal::ZERO {
        return Err(crate::error::money(rusty_money::MoneyError::InvalidRatio));
    }
    let converted = rusty_money::ExchangeRate::new(original.currency(), target, accounting_units)
        .and_then(|rate| rate.convert(&original))
        .and_then(|converted| converted.div(currency_units))
        .map_err(crate::error::money)?;
    Ok(converted.round(target.exponent, rusty_money::Round::HalfUp))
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
    let accounting = &workspace.accounting_currency;
    // A foreign item is valued when its accounting value on the closing date is its
    // currency balance at the rate of the period's latest unreversed
    // valuation, so a movement recorded after the valuation makes it stale.
    // Items whose rule keeps their recorded valuation are not checked.
    let rules = &workspace.revaluation_rules;
    let mut stale_cash = Vec::new();
    for account in &workspace.cash_accounts {
        let id = model::id(&account.id, "cash account")?;
        if account.currency == *accounting || not_revalued(rule_for(rules, &Target::Cash(id), "")) {
            continue;
        }
        if !valued(
            connection,
            schema,
            period.id,
            period.ends_on,
            "cash_account_id",
            id,
            account.balance.as_ref(),
            account.balance_accounting.as_ref(),
            &account.currency,
            accounting,
        )
        .await?
        {
            stale_cash.push(account.name.clone());
        }
    }
    let mut stale_debt = Vec::new();
    for obligation in &workspace.obligations {
        let id = model::id(&obligation.id, "obligation")?;
        if obligation.currency == *accounting
            || not_revalued(rule_for(
                rules,
                &Target::Obligation(id),
                &obligation.class_id,
            ))
        {
            continue;
        }
        if !valued(
            connection,
            schema,
            period.id,
            period.ends_on,
            "obligation_id",
            id,
            obligation.outstanding.as_ref(),
            obligation.outstanding_accounting.as_ref(),
            &obligation.currency,
            accounting,
        )
        .await?
        {
            stale_debt.push(obligation.document_number.clone());
        }
    }
    let latest = workspace.inventory_counts.last();
    let mut uncounted = Vec::new();
    let mut disagreeing = Vec::new();
    for item in &workspace.register_items {
        let quantity = model::decimal(&item.quantity, "register quantity")?;
        let value = amounts::read_money_proto_in(item.value_accounting.as_ref(), accounting)?;
        let line = latest.and_then(|count| count.lines.iter().find(|line| line.item_id == item.id));
        let label = format!("{} {}", item.reference, item.name)
            .trim()
            .to_string();
        match line {
            None if !quantity.is_zero() || !value.is_zero() => uncounted.push(label),
            None => {}
            Some(line) => {
                if model::decimal(&line.counted_quantity, "counted quantity")? != quantity
                    || !amounts::same(
                        &amounts::read_money_proto_in(line.counted_value_accounting.as_ref(), accounting)?,
                        &value,
                    )?
                {
                    disagreeing.push(label);
                }
            }
        }
    }
    let transit: Vec<String> = sqlx::query_scalar!(
        r#"SELECT line.transfer_reference AS "transfer_reference!" FROM se_posting_lines line
         JOIN se_postings posting ON posting.schema_id = line.schema_id AND posting.id = line.posting_id
         WHERE line.schema_id = $1 AND line.transfer_reference IS NOT NULL AND posting.booked_on <= $2
         GROUP BY line.transfer_reference HAVING SUM(line.amount_accounting) <> 0
         ORDER BY line.transfer_reference"#,
        schema, period.ends_on.to_sqlx() as _,
    ).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
    let mut overdue = Vec::new();
    for obligation in &workspace.obligations {
        if model::choice::<api::ObligationKind>(obligation.kind, "obligation kind")?
            == api::ObligationKind::Receivable
            && !obligation.due_on.is_empty()
            && model::date(&obligation.due_on, "due date")? < period.ends_on
            && !amounts::read_money_proto_in(obligation.outstanding.as_ref(), &obligation.currency)?.is_zero()
        {
            overdue.push(format!(
                "{} {}",
                obligation.document_number, obligation.counterparty
            ));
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
    let Some(failed) = checklist
        .checks
        .iter()
        .find(|check| check.blocking && !check.passed)
    else {
        return Ok(());
    };
    Err(Status::failed_precondition(
        match Check::try_from(failed.kind).unwrap_or(Check::Unspecified) {
            Check::ForeignCashRevalued => {
                "Record the closing-rate valuation of every foreign cash and bank account after its last movement, including a zero-difference valuation"
            }
            Check::ForeignObligationsRevalued => {
                "Revalue outstanding foreign receivables and payables at the closing rate after their latest change"
            }
            Check::InventoryCounted => {
                "Record an inventory count that covers every register item with a balance"
            }
            Check::InventoryAgrees => {
                "Settle the inventory differences with postings so the books agree with the count"
            }
            _ => "Complete the closing checklist",
        },
    ))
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
        let original: Option<String> = sqlx::query_scalar!("SELECT statement_fingerprint FROM se_periods WHERE schema_id = $1 AND id = $2", schema, period.id).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
        preview_matches(
            &request.expected_fingerprint,
            original.as_deref().unwrap_or_default(),
        )?;
        return statements::preview(connection, schema, period.id).await;
    }
    require_checklist(&checklist(connection, schema, period.id).await?)?;
    crate::column_types::conversion::require_converted_until(connection, schema, period.ends_on).await?;
    let mut result = statements::preview(connection, schema, period.id).await?;
    preview_matches(&request.expected_fingerprint, &result.fingerprint)?;
    let closed_at: jiff_sqlx::Timestamp = sqlx::query_scalar!(r#"SELECT CURRENT_TIMESTAMP AS "closed_at!: jiff_sqlx::Timestamp""#)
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
    sqlx::query!(
        "UPDATE se_periods SET state = 'closed', closed_at = $3, closed_by = $4, statements = $5, statement_fingerprint = $6 WHERE schema_id = $1 AND id = $2",
        schema, period.id, closed_at.to_sqlx() as _, actor, serde_json::to_value(&result).map_err(crate::error::internal)?,
        &request.expected_fingerprint,
    ).execute(&mut *connection).await.map_err(crate::error::internal)?;
    freeze_period_sources(connection, schema, &period, actor).await?;
    Ok(result)
}

fn period_lock_ref(period_id: i64) -> String {
    format!("period:{period_id}")
}

/// A closed period's statements stand on the source rows it booked, so those
/// rows freeze until the period reopens.
async fn freeze_period_sources(
    connection: &mut PgConnection,
    schema: i64,
    period: &storage::Period,
    actor: Uuid,
) -> Result<(), Status> {
    let sources: Vec<(i64, i64)> = sqlx::query_as(
        "SELECT source_table_id, source_record_id FROM se_postings
         WHERE schema_id = $1 AND period_id = $2 AND source_table_id IS NOT NULL AND source_record_id IS NOT NULL
         UNION
         SELECT source_table_id, source_record_id FROM se_obligations
         WHERE schema_id = $1 AND issued_on BETWEEN $3 AND $4 AND source_table_id IS NOT NULL AND source_record_id IS NOT NULL
         ORDER BY 1, 2",
    )
    .bind(schema)
    .bind(period.id)
    .bind(period.starts_on.to_sqlx())
    .bind(period.ends_on.to_sqlx())
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    crate::tables_data::row_locks::freeze_rows_in_tx(
        connection,
        schema,
        &sources,
        super::ID,
        &period_lock_ref(period.id),
        Some(actor),
        "single_entry_period_closed",
    )
    .await
}

pub(super) async fn reopen(
    connection: &mut PgConnection,
    schema: i64,
    actor: Uuid,
    request: api::ReopenPeriodRequest,
) -> Result<api::Period, Status> {
    require_reopening(
        super::books::settings(connection, schema)
            .await?
            .allow_reopening,
    )?;
    let id = model::id(&request.period_id, "period")?;
    let period = storage::period(connection, schema, id).await?;
    if period.state != api::PeriodState::Closed {
        return Err(Status::failed_precondition(
            "Only a closed period can be reopened",
        ));
    }
    let reason = model::text(&request.reason, "reason for reopening", true, 4096)?;
    let later: bool = sqlx::query_scalar!(r#"SELECT EXISTS (SELECT 1 FROM se_periods WHERE schema_id = $1 AND starts_on > $2) AS "exists!""#, schema, period.starts_on.to_sqlx() as _).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
    if later {
        return Err(Status::failed_precondition(
            "A subsequent period exists; use a dated correction in the open period",
        ));
    }
    let fingerprint = sqlx::query_scalar!(
        "SELECT statement_fingerprint FROM se_periods WHERE schema_id = $1 AND id = $2",
        schema,
        id,
    )
    .fetch_one(&mut *connection)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| crate::error::internal("Closed period missing statement fingerprint"))?;
    preview_matches(&request.expected_fingerprint, &fingerprint)?;
    sqlx::query!(
        "INSERT INTO single_entry_period_history (schema_id, period_id, statements, statement_fingerprint, reason, reopened_by)
        SELECT schema_id, id, statements, statement_fingerprint, $3, $4 FROM se_periods WHERE schema_id = $1 AND id = $2",
        schema, id, reason, actor,
    ).execute(&mut *connection).await.map_err(crate::error::internal)?;
    sqlx::query!("UPDATE se_periods SET state = 'open', closed_at = NULL, closed_by = NULL, statements = NULL, statement_fingerprint = NULL WHERE schema_id = $1 AND id = $2", schema, id).execute(&mut *connection).await.map_err(crate::error::internal)?;
    crate::tables_data::row_locks::release_locks_by_owner_in_tx(
        connection,
        schema,
        super::ID,
        &period_lock_ref(id),
    )
    .await?;
    storage::periods(connection, schema)
        .await?
        .into_iter()
        .find(|value| value.id == request.period_id)
        .ok_or_else(|| Status::not_found("Period not found"))
}

fn require_reopening(allowed: bool) -> Result<(), Status> {
    if !allowed {
        return Err(Status::failed_precondition(
            "Reopening closed periods is disabled in accounting settings; record a correction in an open period",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reopening_requires_the_configured_permission() {
        assert_eq!(
            require_reopening(false).unwrap_err().code(),
            tonic::Code::FailedPrecondition
        );
        assert!(require_reopening(true).is_ok());
    }

    #[test]
    fn only_blocking_checks_prevent_closing() {
        use api::ClosingCheckKind as Check;
        let warning = check(Check::OverdueReceivables, false, vec!["F-1".into()]);
        assert!(
            require_checklist(&api::ClosingChecklist {
                checks: vec![warning.clone()]
            })
            .is_ok()
        );
        let missing = check(Check::InventoryCounted, true, vec!["Goods".into()]);
        assert!(
            require_checklist(&api::ClosingChecklist {
                checks: vec![warning, missing]
            })
            .is_err()
        );
        assert!(check(Check::InventoryAgrees, true, Vec::new()).passed);
    }

    #[test]
    fn closing_requires_the_exact_nonempty_preview() {
        assert!(preview_matches("", "").is_err());
        assert!(preview_matches("before-correction", "after-correction").is_err());
        assert!(preview_matches("reviewed", "reviewed").is_ok());
    }
}

#[cfg(test)]
mod exact_closing_quote_tests {
    use super::*;
    use crate::column_types::money::money_from_decimal;
    use rust_decimal_macros::dec;

    fn of(amount: Decimal, currency: &str) -> IsoMoney {
        money_from_decimal(amount, currency).unwrap()
    }

    #[test]
    fn stored_automatic_quote_keeps_repeating_rates_and_signed_rounding_exact() {
        let evidence = r#"{"accounting_units":"1","currency_units":"24.153"}"#;
        assert_eq!(
            *stored_closing_value(of(dec!(2415.30), "CZK"), "EUR", None, evidence)
                .unwrap()
                .amount(),
            dec!(100)
        );
        assert_eq!(
            *stored_closing_value(of(dec!(-2415.30), "CZK"), "EUR", None, evidence)
                .unwrap()
                .amount(),
            dec!(-100)
        );
        let near_half =
            r#"{"accounting_units":"1","currency_units":"2.0000000000000000000000000001"}"#;
        assert_eq!(
            *stored_closing_value(of(dec!(0.03), "USD"), "EUR", None, near_half)
                .unwrap()
                .amount(),
            dec!(0.02)
        );
        assert!(
            stored_closing_value(
                of(dec!(1), "USD"),
                "EUR",
                None,
                r#"{"accounting_units":"1","currency_units":"0"}"#
            )
            .is_err()
        );
        assert!(
            stored_closing_value(of(dec!(1), "USD"), "EUR", None, "unstructured evidence").is_err()
        );
        let czk = r#"{"accounting_units":"25","currency_units":"3"}"#;
        assert_eq!(
            *stored_closing_value(of(dec!(1), "EUR"), "CZK", None, czk)
                .unwrap()
                .amount(),
            dec!(8.33)
        );
    }
}
