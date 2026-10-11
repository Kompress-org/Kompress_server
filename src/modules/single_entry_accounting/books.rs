use common::proto::komp_ac::single_entry_accounting as api;
use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use rust_decimal::Decimal;
use sqlx::PgConnection;
use tonic::Status;
use uuid::Uuid;

use super::closing_cases::{self, Book};
use super::journal::{self, Settlement};
use super::model::{self, StoredChoice};
use super::storage::{self, Operation, RequestKey};

fn period_dates(starts: &str, ends: &str, previous: Option<Date>) -> Result<(Date, Date), Status> {
    let starts = model::date(starts, "period start")?;
    let ends = model::date(ends, "period end")?;
    if starts > ends {
        return Err(Status::invalid_argument(
            "The accounting period must end on or after its start date",
        ));
    }
    if let Some(previous) = previous {
        let next = previous.tomorrow().map_err(|_| {
            Status::out_of_range("The next period is outside the supported date range")
        })?;
        if starts != next {
            return Err(Status::invalid_argument(
                "The next period must begin immediately after the previous period",
            ));
        }
    }
    Ok((starts, ends))
}

pub(super) async fn open_period(
    connection: &mut PgConnection,
    schema: i64,
    request: api::OpenPeriodRequest,
) -> Result<api::Period, Status> {
    let existing = storage::periods(connection, schema).await?;
    if let Some(period) = existing
        .iter()
        .find(|period| period.starts_on == request.starts_on && period.ends_on == request.ends_on)
    {
        return Ok(period.clone());
    }
    let previous = existing.last();
    if previous.is_some_and(|period| period.state != api::PeriodState::Closed as i32) {
        return Err(Status::failed_precondition(
            "Close the current accounting period before opening the next one",
        ));
    }
    let previous_end = previous
        .map(|period| model::date(&period.ends_on, "previous period end"))
        .transpose()?;
    let (starts, ends) = period_dates(&request.starts_on, &request.ends_on, previous_end)?;
    let id: i64 = sqlx::query_scalar("INSERT INTO single_entry_periods (schema_id, starts_on, ends_on) VALUES ($1, $2, $3) RETURNING id")
        .bind(schema).bind(starts.to_sqlx()).bind(ends.to_sqlx()).fetch_one(connection).await.map_err(crate::error::internal)?;
    Ok(api::Period {
        id: id.to_string(),
        starts_on: starts.to_string(),
        ends_on: ends.to_string(),
        state: api::PeriodState::Open as i32,
        closed_at: String::new(),
    })
}

pub(super) async fn settings(connection: &mut PgConnection, schema: i64) -> Result<api::Settings, Status> {
    let value: Option<(i64, bool)> = sqlx::query_as("SELECT revision, allow_reopening FROM single_entry_settings_history WHERE schema_id = $1 ORDER BY revision DESC LIMIT 1")
        .bind(schema).fetch_optional(connection).await.map_err(crate::error::internal)?;
    Ok(value.map(|(revision, allow_reopening)| api::Settings { revision: revision.to_string(), allow_reopening }).unwrap_or_default())
}

pub(super) async fn save_settings(connection: &mut PgConnection, schema: i64, actor: Uuid, input: api::Settings) -> Result<api::Settings, Status> {
    let current = settings(connection, schema).await?;
    if input.revision != current.revision {
        return Err(Status::aborted("Accounting settings changed; reload them before saving"));
    }
    if input.allow_reopening == current.allow_reopening { return Ok(current); }
    let revision = model::optional_id(&current.revision, "settings revision")?.unwrap_or(0)
        .checked_add(1).ok_or_else(|| Status::out_of_range("Settings revision exhausted"))?;
    sqlx::query("INSERT INTO single_entry_settings_history (schema_id, revision, allow_reopening, changed_by) VALUES ($1, $2, $3, $4)")
        .bind(schema).bind(revision).bind(input.allow_reopening).bind(actor).execute(connection).await.map_err(crate::error::internal)?;
    Ok(api::Settings { revision: revision.to_string(), allow_reopening: input.allow_reopening })
}

pub(super) fn cash_statement_item(kind: api::CashAccountKind, selected: i32) -> Result<api::StatementItem, Status> {
    use api::StatementItem as Item;
    let item = if selected == Item::Unspecified as i32 {
        if kind == api::CashAccountKind::Cash { Item::Cash } else { Item::BankBalances }
    } else { model::choice(selected, "cash account statement category")? };
    if !matches!((kind, item), (api::CashAccountKind::Cash, Item::Cash)
        | (api::CashAccountKind::Bank, Item::BankBalances | Item::FinancialAssets | Item::OtherShortTermFinancialAssets)) {
        return Err(Status::invalid_argument("Choose a statement category appropriate for this cash or bank account"));
    }
    Ok(item)
}

pub(super) async fn save_cash_account(
    connection: &mut PgConnection,
    schema: i64,
    actor: Uuid,
    request: api::SaveCashAccountRequest,
) -> Result<api::CashAccount, Status> {
    let input = request
        .account
        .ok_or_else(|| Status::invalid_argument("A cash or bank account is required"))?;
    let id = model::optional_id(&input.id, "cash account")?;
    let kind: api::CashAccountKind = model::choice(input.kind, "cash account kind")?;
    cash_statement_item(kind, input.statement_item)?;
    let name = model::text(&input.name, "account name", true, 256)?;
    crate::column_types::money::require_iso_currency_code(&input.currency)
        .map_err(Status::invalid_argument)?;
    let iban = if input.iban.trim().is_empty() {
        String::new()
    } else {
        crate::column_types::iban::normalize_iban(&input.iban)?.electronic
    };
    if kind == api::CashAccountKind::Cash && !iban.is_empty() {
        return Err(Status::invalid_argument(
            "A cash account cannot have a bank IBAN",
        ));
    }
    let id = if let Some(id) = id {
        let previous = storage::cash_account(connection, schema, id, None).await?;
        let used: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM single_entry_journal WHERE schema_id = $1 AND cash_account_id = $2)")
            .bind(schema).bind(id).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
        if used
            && (previous.kind != input.kind
                || previous.currency != input.currency
                || previous.iban != iban)
        {
            return Err(Status::failed_precondition(
                "An account with recorded movements must retain its kind, currency and IBAN; create another account",
            ));
        }
        sqlx::query("UPDATE single_entry_cash_accounts SET name = $3, kind = $4, currency = $5, iban = $6, statement_item = $7 WHERE schema_id = $1 AND id = $2")
            .bind(schema).bind(id).bind(name).bind(kind.storage()).bind(&input.currency).bind(iban).bind(input.statement_item)
            .execute(&mut *connection).await.map_err(crate::error::internal)?;
        id
    } else {
        sqlx::query_scalar("INSERT INTO single_entry_cash_accounts (schema_id, name, kind, currency, iban, statement_item) VALUES ($1, $2, $3, $4, $5, $6) RETURNING id")
            .bind(schema).bind(name).bind(kind.storage()).bind(&input.currency).bind(iban).bind(input.statement_item)
            .fetch_one(&mut *connection).await.map_err(crate::error::internal)?
    };
    let account = storage::cash_account(connection, schema, id, None).await?;
    sqlx::query("INSERT INTO single_entry_cash_account_history (schema_id, account_id, snapshot, changed_by) VALUES ($1, $2, $3, $4)")
        .bind(schema).bind(id).bind(serde_json::to_value(&account).map_err(crate::error::internal)?).bind(actor)
        .execute(connection).await.map_err(crate::error::internal)?;
    Ok(account)
}

pub(super) async fn save_register_item(
    connection: &mut PgConnection,
    schema: i64,
    request: api::SaveRegisterItemRequest,
) -> Result<api::RegisterItem, Status> {
    let input = request
        .item
        .ok_or_else(|| Status::invalid_argument("An auxiliary register item is required"))?;
    let id = model::optional_id(&input.id, "register item")?;
    let kind: api::RegisterKind = model::choice(input.kind, "register kind")?;
    let name = model::text(&input.name, "item name", true, 512)?;
    let reference = model::text(&input.reference, "item reference", true, 256)?;
    let description = model::text(&input.description, "description", false, 4096)?;
    let unit = model::text(&input.quantity_unit, "quantity unit", false, 64)?;
    let id = if let Some(id) = id {
        let previous = storage::register_item(connection, schema, id, None).await?;
        let used: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM single_entry_register_movements WHERE schema_id = $1 AND item_id = $2)")
            .bind(schema).bind(id).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
        if used
            && (previous.kind != input.kind
                || previous.quantity_unit != unit
                || previous.reference != reference)
        {
            return Err(Status::failed_precondition(
                "An item with recorded movements must retain its register kind, reference and quantity unit",
            ));
        }
        sqlx::query("UPDATE single_entry_register_items SET kind = $3, name = $4, reference = $5, description = $6, quantity_unit = $7 WHERE schema_id = $1 AND id = $2")
            .bind(schema).bind(id).bind(kind.storage()).bind(name).bind(reference).bind(description).bind(unit)
            .execute(&mut *connection).await.map_err(crate::error::internal)?;
        id
    } else {
        sqlx::query_scalar("INSERT INTO single_entry_register_items (schema_id, kind, name, reference, description, quantity_unit) VALUES ($1, $2, $3, $4, $5, $6) RETURNING id")
            .bind(schema).bind(kind.storage()).bind(name).bind(reference).bind(description).bind(unit)
            .fetch_one(&mut *connection).await.map_err(crate::error::internal)?
    };
    storage::register_item(connection, schema, id, None).await
}

fn validate_movement(
    kind: api::RegisterMovementKind,
    register: api::RegisterKind,
    quantity: Decimal,
    value: Decimal,
    case: Option<api::ClosingCase>,
    tax: &[model::Allocation],
) -> Result<(), Status> {
    use api::RegisterMovementKind::*;
    // Valuation adjustments are written off like depreciation (§ 16(3), § 16a(3)).
    let depreciable = matches!(
        register,
        api::RegisterKind::TangibleAsset
            | api::RegisterKind::IntangibleAsset
            | api::RegisterKind::ActiveValuationAdjustment
            | api::RegisterKind::PassiveValuationAdjustment
    );
    let valid = match kind {
        Acquisition | OpeningBalance => {
            quantity >= Decimal::ZERO
                && value >= Decimal::ZERO
                && (!quantity.is_zero() || !value.is_zero())
        }
        Disposal => {
            quantity <= Decimal::ZERO
                && value <= Decimal::ZERO
                && (!quantity.is_zero() || !value.is_zero())
        }
        Depreciation => depreciable && quantity.is_zero() && value < Decimal::ZERO,
        Adjustment => !quantity.is_zero() || !value.is_zero() || !tax.is_empty(),
        Unspecified => false,
    };
    if !valid {
        return Err(Status::invalid_argument(
            "The quantity and value changes do not match this register operation",
        ));
    }
    closing_cases::validate(case, Book::Register(register, kind), tax)
}

pub(super) async fn post_register_movement(
    connection: &mut PgConnection,
    schema: i64,
    role: &str,
    actor: Uuid,
    request: api::PostRegisterMovementRequest,
) -> Result<api::RegisterMovement, Status> {
    let key = RequestKey::new(
        &request.request_key,
        Operation::PostRegisterMovement,
        &request,
        actor,
    )?;
    if let Some(id) = key.existing(connection, schema).await? {
        return storage::register_movement(connection, schema, id).await;
    }
    let input = request
        .movement
        .ok_or_else(|| Status::invalid_argument("A register movement is required"))?;
    if !input.id.is_empty() || !input.journal_entry_id.is_empty() {
        return Err(Status::invalid_argument(
            "Register movements are immutable; record a correcting movement",
        ));
    }
    let period =
        storage::open_period(connection, schema, model::id(&input.period_id, "period")?).await?;
    let date = model::date(&input.effective_on, "movement date")?;
    if date < period.starts_on || date > period.ends_on {
        return Err(Status::invalid_argument(
            "The movement date is outside the selected period",
        ));
    }
    let item_id = model::id(&input.item_id, "register item")?;
    let item = storage::register_item(connection, schema, item_id, None).await?;
    let register: api::RegisterKind = model::choice(item.kind, "register kind")?;
    let kind: api::RegisterMovementKind = model::choice(input.kind, "movement kind")?;
    let quantity = model::decimal(&input.quantity_change, "quantity change")?;
    let value = model::eur(&input.value_change_eur)?;
    if item.quantity_unit.is_empty() && !quantity.is_zero() {
        return Err(Status::invalid_argument(
            "Specify a quantity unit before recording quantity movements",
        ));
    }
    let case: Option<api::ClosingCase> = model::optional_choice(input.closing_case, "closing case")?;
    let tax = model::allocations(&request.closing_allocations)?;
    validate_movement(kind, register, quantity, value, case, &tax)?;
    let document = model::text(&input.document_number, "document number", true, 256)?;
    let reason = model::text(&input.reason, "movement reason", true, 4096)?;
    let source = storage::validate_source(connection, schema, role, input.source.as_ref()).await?;
    if kind == api::RegisterMovementKind::OpeningBalance {
        let previous: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM single_entry_periods WHERE schema_id = $1 AND starts_on < $2)
                 OR EXISTS (SELECT 1 FROM single_entry_register_movements WHERE schema_id = $1 AND item_id = $3)",
        ).bind(schema).bind(period.starts_on.to_sqlx()).bind(item_id).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
        if previous || date != period.starts_on {
            return Err(Status::failed_precondition(
                "An opening value is the item's first movement on the initial period's opening date",
            ));
        }
    }
    let journal_id = if !tax.is_empty() {
        // A closing operation belongs to the closing date (§ 8(4) of the decree).
        let entry = api::JournalEntry {
            period_id: period.id.to_string(),
            booked_on: period.ends_on.to_string(),
            document_number: document.clone(),
            description: reason.clone(),
            kind: api::EntryKind::ClosingAdjustment as i32,
            amount: "0".into(),
            amount_eur: "0".into(),
            exchange_rate: "1".into(),
            allocations: tax.iter().map(model::Allocation::to_proto).collect(),
            closing_case: input.closing_case,
            ..Default::default()
        };
        let entry = journal::prepare(connection, schema, &entry).await?;
        Some(
            journal::insert(
                connection,
                schema,
                actor,
                &entry,
                source,
                None,
                &Settlement::default(),
            )
            .await?,
        )
    } else {
        None
    };
    let id: i64 = sqlx::query_scalar(
        "INSERT INTO single_entry_register_movements
             (schema_id, period_id, item_id, effective_on, kind, quantity_change, value_change_eur, document_number, reason,
              journal_entry_id, source_table_id, source_record_id, source_revision, created_by, closing_case)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15) RETURNING id",
    ).bind(schema).bind(period.id).bind(item_id).bind(date.to_sqlx()).bind(kind.storage()).bind(quantity).bind(value).bind(document).bind(reason)
        .bind(journal_id).bind(source.map(|value| value.table)).bind(source.map(|value| value.record)).bind(source.map(|value| value.revision)).bind(actor)
        .bind(case.map(StoredChoice::storage))
        .fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
    let negative: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM (
             SELECT SUM(quantity_change) OVER (ORDER BY effective_on, id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS quantity,
                    SUM(value_change_eur) OVER (ORDER BY effective_on, id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS value
             FROM single_entry_register_movements WHERE schema_id = $1 AND item_id = $2
         ) balances WHERE quantity < 0 OR value < 0)",
    ).bind(schema).bind(item_id).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
    if negative {
        return Err(Status::failed_precondition(
            "The movement would create a negative register quantity or value; check its date and later movements",
        ));
    }
    key.complete(connection, schema, id).await?;
    storage::register_movement(connection, schema, id).await
}

pub(super) async fn workspace(
    connection: &mut PgConnection,
    schema: i64,
    requested_period: &str,
) -> Result<api::Workspace, Status> {
    let periods = storage::periods(connection, schema).await?;
    let selected = match model::optional_id(requested_period, "period")? {
        Some(id) => Some(storage::period(connection, schema, id).await?),
        None => match periods.last() {
            Some(period) => {
                Some(storage::period(connection, schema, model::id(&period.id, "period")?).await?)
            }
            None => None,
        },
    };
    let as_of = selected.map(|period| period.ends_on);
    let mut result = api::Workspace {
        periods,
        settings: Some(settings(connection, schema).await?),
        comparatives: match selected { Some(period) => super::statements::comparatives(connection, schema, period.id).await?, None => None },
        ..Default::default()
    };
    let ids: Vec<i64> = sqlx::query_scalar(
        "SELECT id FROM single_entry_cash_accounts WHERE schema_id = $1 ORDER BY name, id",
    )
    .bind(schema)
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    for id in ids {
        result
            .cash_accounts
            .push(storage::cash_account(connection, schema, id, as_of).await?);
    }
    let ids: Vec<i64> = sqlx::query_scalar("SELECT id FROM single_entry_journal WHERE schema_id = $1 AND period_id = $2 ORDER BY booked_on, id")
        .bind(schema).bind(selected.map(|period| period.id)).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
    for id in ids {
        result
            .entries
            .push(storage::entry(connection, schema, id).await?);
    }
    let ids: Vec<i64> = sqlx::query_scalar("SELECT id FROM single_entry_obligations WHERE schema_id = $1 AND ($2::DATE IS NULL OR COALESCE((SELECT starts_on FROM single_entry_periods WHERE id = opening_period_id), issued_on) <= $2) ORDER BY issued_on, id")
        .bind(schema).bind(as_of.map(|date| date.to_sqlx())).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
    for id in ids {
        result
            .obligations
            .push(storage::obligation(connection, schema, id, as_of).await?);
    }
    let ids: Vec<i64> = sqlx::query_scalar("SELECT id FROM single_entry_register_items WHERE schema_id = $1 ORDER BY kind, reference, id")
        .bind(schema).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
    for id in ids {
        result
            .register_items
            .push(storage::register_item(connection, schema, id, as_of).await?);
    }
    let ids: Vec<i64> = sqlx::query_scalar("SELECT id FROM single_entry_register_movements WHERE schema_id = $1 AND period_id = $2 ORDER BY effective_on, id")
        .bind(schema).bind(selected.map(|period| period.id)).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
    for id in ids {
        result
            .register_movements
            .push(storage::register_movement(connection, schema, id).await?);
    }
    if let Some(period) = selected {
        result.inventory_counts = super::inventory::counts(connection, schema, period.id).await?;
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn consecutive_periods_support_exceptional_periods_and_leap_days() {
        assert!(period_dates("2026-06-01", "2026-12-31", None).is_ok());
        assert!(period_dates("2026-12-01", "2027-11-30", None).is_ok());
        assert!(period_dates("2026-06-01", "2026-05-31", None).is_err());
        let leap = Some("2024-02-28".parse().unwrap());
        assert!(period_dates("2024-02-29", "2024-12-31", leap).is_ok());
        assert!(period_dates("2024-03-01", "2024-12-31", leap).is_err());
        assert!(
            period_dates(
                "2027-01-01",
                "2027-12-31",
                Some("2026-12-31".parse().unwrap())
            )
            .is_ok()
        );
    }

    #[test]
    fn bank_statement_classification_accepts_deposits_but_rejects_unrelated_assets() {
        use api::{CashAccountKind as Kind, StatementItem as Item};
        assert_eq!(cash_statement_item(Kind::Bank, 0).unwrap(), Item::BankBalances);
        assert_eq!(cash_statement_item(Kind::Bank, Item::FinancialAssets as i32).unwrap(), Item::FinancialAssets);
        assert!(cash_statement_item(Kind::Bank, Item::OtherShortTermFinancialAssets as i32).is_ok());
        assert!(cash_statement_item(Kind::Bank, Item::Inventory as i32).is_err());
        assert!(cash_statement_item(Kind::Cash, Item::FinancialAssets as i32).is_err());
        assert!(cash_statement_item(Kind::Bank, 999).is_err());
    }

    #[test]
    fn book_depreciation_and_tax_depreciation_can_have_different_amounts() {
        use api::{RegisterKind as Register, RegisterMovementKind as Movement};
        let tax = [model::Allocation {
            category: api::TaxCategory::OtherDeductibleExpense,
            amount: dec!(1200),
        }];
        let case = Some(api::ClosingCase::Depreciation);
        assert!(validate_movement(Movement::Depreciation, Register::TangibleAsset, Decimal::ZERO, dec!(-1000), case, &tax).is_ok());
        assert!(validate_movement(Movement::Depreciation, Register::TangibleAsset, Decimal::ZERO, dec!(-1000), None, &[]).is_ok());
        assert!(validate_movement(Movement::Depreciation, Register::TangibleAsset, Decimal::ZERO, dec!(-1000), None, &tax).is_err());
        assert!(validate_movement(Movement::Depreciation, Register::InventoryOther, Decimal::ZERO, dec!(-1000), case, &tax).is_err());
        assert!(validate_movement(Movement::Depreciation, Register::TangibleAsset, dec!(-1), dec!(-1000), case, &tax).is_err());
        let write_off = Some(api::ClosingCase::AdjustmentWriteOff);
        assert!(validate_movement(Movement::Depreciation, Register::ActiveValuationAdjustment, Decimal::ZERO, dec!(-1000), write_off, &tax).is_ok());
    }

    #[test]
    fn a_tax_only_correction_does_not_change_the_asset_book_value() {
        use api::{RegisterKind as Register, RegisterMovementKind as Movement};
        let tax = [model::Allocation {
            category: api::TaxCategory::OtherDeductibleExpense,
            amount: dec!(-200),
        }];
        let case = Some(api::ClosingCase::Depreciation);
        assert!(validate_movement(Movement::Adjustment, Register::TangibleAsset, Decimal::ZERO, Decimal::ZERO, case, &tax).is_ok());
        assert!(validate_movement(Movement::Adjustment, Register::TangibleAsset, Decimal::ZERO, Decimal::ZERO, None, &[]).is_err());
        assert!(validate_movement(Movement::Acquisition, Register::TangibleAsset, dec!(1), dec!(1000), case, &tax).is_err());
    }
}
