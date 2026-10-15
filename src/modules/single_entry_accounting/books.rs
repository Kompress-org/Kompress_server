use common::proto::komp_ac::single_entry_accounting as api;
use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use sqlx::PgConnection;
use tonic::Status;
use uuid::Uuid;

use super::model::{self, StoredChoice};
use super::{form, storage};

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

pub(super) async fn settings(
    connection: &mut PgConnection,
    schema: i64,
) -> Result<api::Settings, Status> {
    let value: Option<(i64, bool, Option<i64>)> = sqlx::query_as("SELECT revision, allow_reopening, transit_line_id FROM single_entry_settings_history WHERE schema_id = $1 ORDER BY revision DESC LIMIT 1")
        .bind(schema).fetch_optional(connection).await.map_err(crate::error::internal)?;
    Ok(value
        .map(|(revision, allow_reopening, transit)| api::Settings {
            revision: revision.to_string(),
            allow_reopening,
            transit_line_id: transit.map(|id| id.to_string()).unwrap_or_default(),
        })
        .unwrap_or_default())
}

pub(super) async fn save_settings(
    connection: &mut PgConnection,
    schema: i64,
    actor: Uuid,
    input: api::Settings,
) -> Result<api::Settings, Status> {
    let current = settings(connection, schema).await?;
    if input.revision != current.revision {
        return Err(Status::aborted(
            "Accounting settings changed; reload them before saving",
        ));
    }
    if input.allow_reopening == current.allow_reopening
        && input.transit_line_id == current.transit_line_id
    {
        return Ok(current);
    }
    let transit = form::optional_line(
        connection,
        schema,
        &input.transit_line_id,
        &[api::LineSection::Asset],
        "money in transit",
    )
    .await?;
    let revision = model::optional_id(&current.revision, "settings revision")?
        .unwrap_or(0)
        .checked_add(1)
        .ok_or_else(|| Status::out_of_range("Settings revision exhausted"))?;
    sqlx::query("INSERT INTO single_entry_settings_history (schema_id, revision, allow_reopening, transit_line_id, changed_by) VALUES ($1, $2, $3, $4, $5)")
        .bind(schema).bind(revision).bind(input.allow_reopening).bind(transit).bind(actor).execute(connection).await.map_err(crate::error::internal)?;
    Ok(api::Settings {
        revision: revision.to_string(),
        allow_reopening: input.allow_reopening,
        transit_line_id: input.transit_line_id,
    })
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
    let line = form::assigned_line(
        connection,
        schema,
        &input.line_id,
        &[api::LineSection::Asset],
        "account",
    )
    .await?;
    let overdraft = form::optional_line(
        connection,
        schema,
        &input.overdraft_line_id,
        &[api::LineSection::Liability],
        "overdraft",
    )
    .await?;
    if kind == api::CashAccountKind::Cash && overdraft.is_some() {
        return Err(Status::invalid_argument("A cash account is not overdrawn"));
    }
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
        let used: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM single_entry_posting_lines WHERE schema_id = $1 AND cash_account_id = $2)")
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
        sqlx::query("UPDATE single_entry_cash_accounts SET name = $3, kind = $4, currency = $5, iban = $6, line_id = $7, overdraft_line_id = $8 WHERE schema_id = $1 AND id = $2")
            .bind(schema).bind(id).bind(name).bind(kind.storage()).bind(&input.currency).bind(iban).bind(line).bind(overdraft)
            .execute(&mut *connection).await.map_err(crate::error::internal)?;
        id
    } else {
        sqlx::query_scalar("INSERT INTO single_entry_cash_accounts (schema_id, name, kind, currency, iban, line_id, overdraft_line_id) VALUES ($1, $2, $3, $4, $5, $6, $7) RETURNING id")
            .bind(schema).bind(name).bind(kind.storage()).bind(&input.currency).bind(iban).bind(line).bind(overdraft)
            .fetch_one(&mut *connection).await.map_err(crate::error::internal)?
    };
    let account = storage::cash_account(connection, schema, id, None).await?;
    sqlx::query("INSERT INTO single_entry_cash_account_history (schema_id, account_id, snapshot, changed_by) VALUES ($1, $2, $3, $4)")
        .bind(schema).bind(id).bind(serde_json::to_value(&account).map_err(crate::error::internal)?).bind(actor)
        .execute(connection).await.map_err(crate::error::internal)?;
    Ok(account)
}

/// Saves an income or expense category. A category keeps its kind once
/// postings use it; its name and statement line may change, and closed
/// periods keep the figures they were closed with.
pub(super) async fn save_category(
    connection: &mut PgConnection,
    schema: i64,
    actor: Uuid,
    request: api::SaveCategoryRequest,
) -> Result<api::Category, Status> {
    let input = request
        .category
        .ok_or_else(|| Status::invalid_argument("An income or expense category is required"))?;
    let id = model::optional_id(&input.id, "category")?;
    let kind: api::CategoryKind = model::choice(input.kind, "category kind")?;
    // A category without a line stays outside the tax base.
    let line = form::optional_line(
        connection,
        schema,
        &input.line_id,
        &[form::category_section(kind)],
        "category",
    )
    .await?;
    let name = model::text(&input.name, "category name", true, 256)?;
    if let Some(id) = id {
        let previous = storage::category(connection, schema, id).await?;
        if previous.kind != input.kind {
            let used: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM single_entry_posting_lines WHERE schema_id = $1 AND category_id = $2)")
                .bind(schema).bind(id).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
            if used {
                return Err(Status::failed_precondition(
                    "A category with postings must remain income or expense; create another category",
                ));
            }
        }
    }
    let taken: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM single_entry_categories WHERE schema_id = $1 AND name = $2 AND id IS DISTINCT FROM $3)")
        .bind(schema).bind(&name).bind(id).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
    if taken {
        return Err(Status::already_exists(
            "Another category already has this name",
        ));
    }
    let id = if let Some(id) = id {
        // The revision is compared in the update itself so concurrent saves cannot both pass.
        let updated = sqlx::query("UPDATE single_entry_categories SET name = $3, kind = $4, line_id = $5, archived = $6 WHERE schema_id = $1 AND id = $2 AND row_revision = $7")
            .bind(schema).bind(id).bind(name).bind(kind.storage()).bind(line).bind(input.archived)
            .bind(model::id(&input.revision, "revision")?)
            .execute(&mut *connection).await.map_err(crate::error::internal)?;
        if updated.rows_affected() == 0 {
            return Err(crate::tables_data::status::row_stale(
                "This category has changed; reload it before saving".into(),
            ));
        }
        id
    } else {
        sqlx::query_scalar("INSERT INTO single_entry_categories (schema_id, name, kind, line_id, archived) VALUES ($1, $2, $3, $4, $5) RETURNING id")
            .bind(schema).bind(name).bind(kind.storage()).bind(line).bind(input.archived)
            .fetch_one(&mut *connection).await.map_err(crate::error::internal)?
    };
    let category = storage::category(connection, schema, id).await?;
    sqlx::query("INSERT INTO single_entry_category_history (schema_id, category_id, snapshot, changed_by) VALUES ($1, $2, $3, $4)")
        .bind(schema).bind(id).bind(serde_json::to_value(&category).map_err(crate::error::internal)?).bind(actor)
        .execute(connection).await.map_err(crate::error::internal)?;
    Ok(category)
}

/// Saves a class of register items, receivables or payables. A class keeps
/// its book once items use it; its name and statement line may change, and
/// closed periods keep the figures they were closed with.
pub(super) async fn save_book_class(
    connection: &mut PgConnection,
    schema: i64,
    actor: Uuid,
    request: api::SaveBookClassRequest,
) -> Result<api::BookClass, Status> {
    let input = request.book_class.ok_or_else(|| {
        Status::invalid_argument("A register, receivable or payable class is required")
    })?;
    let id = model::optional_id(&input.id, "class")?;
    let book: api::ClassBook = model::choice(input.book, "class book")?;
    let line = form::assigned_line(
        connection,
        schema,
        &input.line_id,
        form::class_sections(book),
        "class",
    )
    .await?;
    let name = model::text(&input.name, "class name", true, 256)?;
    if let Some(id) = id {
        let previous = storage::book_class(connection, schema, id).await?;
        if previous.book != input.book {
            let used: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM single_entry_register_items WHERE schema_id = $1 AND class_id = $2)
                     OR EXISTS (SELECT 1 FROM single_entry_obligations WHERE schema_id = $1 AND class_id = $2)
                     OR EXISTS (SELECT 1 FROM single_entry_revaluation_rules WHERE schema_id = $1 AND class_id = $2)",
            ).bind(schema).bind(id).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
            if used {
                return Err(Status::failed_precondition(
                    "A class in use must keep its register, receivables or payables; create another class",
                ));
            }
        }
    }
    let taken: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM single_entry_book_classes WHERE schema_id = $1 AND name = $2 AND id IS DISTINCT FROM $3)")
        .bind(schema).bind(&name).bind(id).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
    if taken {
        return Err(Status::already_exists(
            "Another class already has this name",
        ));
    }
    let id = if let Some(id) = id {
        // The revision is compared in the update itself so concurrent saves cannot both pass.
        let updated = sqlx::query("UPDATE single_entry_book_classes SET name = $3, book = $4, line_id = $5, archived = $6 WHERE schema_id = $1 AND id = $2 AND row_revision = $7")
            .bind(schema).bind(id).bind(name).bind(book.storage()).bind(line).bind(input.archived)
            .bind(model::id(&input.revision, "revision")?)
            .execute(&mut *connection).await.map_err(crate::error::internal)?;
        if updated.rows_affected() == 0 {
            return Err(crate::tables_data::status::row_stale(
                "This class has changed; reload it before saving".into(),
            ));
        }
        id
    } else {
        sqlx::query_scalar("INSERT INTO single_entry_book_classes (schema_id, name, book, line_id, archived) VALUES ($1, $2, $3, $4, $5) RETURNING id")
            .bind(schema).bind(name).bind(book.storage()).bind(line).bind(input.archived)
            .fetch_one(&mut *connection).await.map_err(crate::error::internal)?
    };
    let class = storage::book_class(connection, schema, id).await?;
    sqlx::query("INSERT INTO single_entry_book_class_history (schema_id, class_id, snapshot, changed_by) VALUES ($1, $2, $3, $4)")
        .bind(schema).bind(id).bind(serde_json::to_value(&class).map_err(crate::error::internal)?).bind(actor)
        .execute(connection).await.map_err(crate::error::internal)?;
    Ok(class)
}

/// The class an item is assigned. An archived class stays on the items that
/// already have it and is not offered for others.
pub(super) async fn assigned_class(
    connection: &mut PgConnection,
    schema: i64,
    value: &str,
    book: api::ClassBook,
    previous: Option<&str>,
) -> Result<i64, Status> {
    let id = model::id(value, "class")?;
    let class = storage::book_class(connection, schema, id).await?;
    if class.book != book as i32 {
        return Err(Status::invalid_argument(
            "Select a class of the item's register, receivables or payables",
        ));
    }
    if class.archived && previous != Some(value) {
        return Err(Status::invalid_argument(
            "An archived class is not assigned to further items",
        ));
    }
    Ok(id)
}

/// Saves how a foreign cash account or the obligations of a class are
/// valued at the closing rate.
pub(super) async fn save_revaluation_rule(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    schema: i64,
    profile: &str,
    actor: Uuid,
    request: api::SaveRevaluationRuleRequest,
) -> Result<api::RevaluationRule, Status> {
    let input = request
        .rule
        .ok_or_else(|| Status::invalid_argument("A revaluation rule is required"))?;
    let id = model::optional_id(&input.id, "revaluation rule")?;
    let account = model::optional_id(&input.cash_account_id, "cash account")?;
    let class = model::optional_id(&input.class_id, "class")?;
    match (account, class) {
        (Some(account), None) => {
            if storage::cash_account(&mut **tx, schema, account, None)
                .await?
                .currency
                == storage::accounting_currency(&mut **tx, schema).await?
            {
                return Err(Status::invalid_argument(
                    "Accounts in the accounting currency retain their recorded value",
                ));
            }
        }
        (None, Some(class)) => {
            let book = model::choice::<api::ClassBook>(
                storage::book_class(&mut **tx, schema, class).await?.book,
                "class book",
            )?;
            if book == api::ClassBook::Register {
                return Err(Status::invalid_argument(
                    "Only receivables and payables are valued at the closing rate",
                ));
            }
        }
        _ => {
            return Err(Status::invalid_argument(
                "A revaluation rule applies to one foreign cash account or one receivable or payable class",
            ));
        }
    }
    let mode: api::RevaluationMode = model::choice(input.mode, "revaluation mode")?;
    let reason = model::text(
        &input.reason,
        "reason",
        mode == api::RevaluationMode::NotApplicable,
        4096,
    )?;
    let rate_source = model::text(&input.rate_source, "rate source", false, 256)?;
    let automatic = mode == api::RevaluationMode::Automatic;
    if mode != api::RevaluationMode::NotApplicable && !reason.is_empty() {
        return Err(Status::invalid_argument(
            "Only items that keep their recorded valuation state a reason",
        ));
    }
    let rate_policy = if automatic {
        Some(model::choice::<api::RatePolicy>(
            input.rate_policy,
            "rate policy",
        )?)
    } else if input.rate_policy != 0 || !rate_source.is_empty() {
        return Err(Status::invalid_argument(
            "Only automatic valuation selects a rate policy and source",
        ));
    } else {
        None
    };
    if !rate_source.is_empty() {
        crate::currency_conversion::validate_source(tx, profile, &rate_source).await?;
    }
    let gain = model::optional_id(&input.gain_category_id, "exchange gain category")?;
    let loss = model::optional_id(&input.loss_category_id, "exchange loss category")?;
    if account.is_none() || mode == api::RevaluationMode::NotApplicable {
        if gain.is_some() || loss.is_some() {
            return Err(Status::invalid_argument(
                "Only a revalued cash account names exchange difference categories",
            ));
        }
    } else {
        for (id, kind) in [
            (gain, api::CategoryKind::Income),
            (loss, api::CategoryKind::Expense),
        ] {
            let id = id.ok_or_else(|| Status::invalid_argument("Select the income category for exchange gains and the expense category for losses"))?;
            let category = storage::category(&mut **tx, schema, id).await?;
            if category.archived || category.kind != kind as i32 {
                return Err(Status::invalid_argument(
                    "Select a current income category for exchange gains and an expense category for losses",
                ));
            }
        }
    }
    let id = if let Some(id) = id {
        let previous = storage::revaluation_rule(&mut **tx, schema, id).await?;
        if previous.cash_account_id != input.cash_account_id || previous.class_id != input.class_id
        {
            return Err(Status::invalid_argument(
                "A revaluation rule keeps its account or class",
            ));
        }
        // The revision is compared in the update itself so concurrent saves cannot both pass.
        let updated = sqlx::query(
            "UPDATE single_entry_revaluation_rules SET mode = $3, reason = $4, rate_policy = $5, rate_source = $6, gain_category_id = $7, loss_category_id = $8
             WHERE schema_id = $1 AND id = $2 AND row_revision = $9",
        ).bind(schema).bind(id).bind(mode.storage()).bind(&reason).bind(rate_policy.map(|value| value.storage())).bind(&rate_source)
            .bind(gain).bind(loss).bind(model::id(&input.revision, "revision")?)
            .execute(&mut **tx).await.map_err(crate::error::internal)?;
        if updated.rows_affected() == 0 {
            return Err(crate::tables_data::status::row_stale(
                "This revaluation rule has changed; reload it before saving".into(),
            ));
        }
        id
    } else {
        let taken: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM single_entry_revaluation_rules WHERE schema_id = $1 AND (cash_account_id = $2 OR class_id = $3))",
        ).bind(schema).bind(account).bind(class).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        if taken {
            return Err(Status::already_exists(
                "This account or class already has a revaluation rule",
            ));
        }
        sqlx::query_scalar(
            "INSERT INTO single_entry_revaluation_rules (schema_id, cash_account_id, class_id, mode, reason, rate_policy, rate_source, gain_category_id, loss_category_id)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) RETURNING id",
        ).bind(schema).bind(account).bind(class).bind(mode.storage()).bind(&reason).bind(rate_policy.map(|value| value.storage())).bind(&rate_source)
            .bind(gain).bind(loss)
            .fetch_one(&mut **tx).await.map_err(crate::error::internal)?
    };
    let rule = storage::revaluation_rule(&mut **tx, schema, id).await?;
    sqlx::query("INSERT INTO single_entry_revaluation_rule_history (schema_id, rule_id, snapshot, changed_by) VALUES ($1, $2, $3, $4)")
        .bind(schema).bind(id).bind(serde_json::to_value(&rule).map_err(crate::error::internal)?).bind(actor)
        .execute(&mut **tx).await.map_err(crate::error::internal)?;
    Ok(rule)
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
    let previous = match id {
        Some(id) => Some(storage::register_item(connection, schema, id, None).await?),
        None => None,
    };
    let class = assigned_class(
        connection,
        schema,
        &input.class_id,
        api::ClassBook::Register,
        previous.as_ref().map(|item| item.class_id.as_str()),
    )
    .await?;
    let name = model::text(&input.name, "item name", true, 512)?;
    let reference = model::text(&input.reference, "item reference", true, 256)?;
    let description = model::text(&input.description, "description", false, 4096)?;
    let unit = model::text(&input.quantity_unit, "quantity unit", false, 64)?;
    let id = if let (Some(id), Some(previous)) = (id, previous) {
        let used: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM single_entry_posting_lines WHERE schema_id = $1 AND register_item_id = $2)")
            .bind(schema).bind(id).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
        if used
            && (previous.class_id != input.class_id
                || previous.quantity_unit != unit
                || previous.reference != reference)
        {
            return Err(Status::failed_precondition(
                "An item with postings must retain its class, reference and quantity unit",
            ));
        }
        sqlx::query("UPDATE single_entry_register_items SET class_id = $3, name = $4, reference = $5, description = $6, quantity_unit = $7 WHERE schema_id = $1 AND id = $2")
            .bind(schema).bind(id).bind(class).bind(name).bind(reference).bind(description).bind(unit)
            .execute(&mut *connection).await.map_err(crate::error::internal)?;
        id
    } else {
        sqlx::query_scalar("INSERT INTO single_entry_register_items (schema_id, class_id, name, reference, description, quantity_unit) VALUES ($1, $2, $3, $4, $5, $6) RETURNING id")
            .bind(schema).bind(class).bind(name).bind(reference).bind(description).bind(unit)
            .fetch_one(&mut *connection).await.map_err(crate::error::internal)?
    };
    storage::register_item(connection, schema, id, None).await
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
        comparatives: match selected {
            Some(period) => super::statements::comparatives(connection, schema, period.id).await?,
            None => None,
        },
        categories: storage::categories(connection, schema).await?,
        classes: storage::book_classes(connection, schema).await?,
        revaluation_rules: storage::revaluation_rules(connection, schema).await?,
        form_lines: storage::form_lines(connection, schema).await?,
        accounting_currency: storage::accounting_currency(connection, schema).await?,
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
    let ids: Vec<i64> = sqlx::query_scalar("SELECT id FROM single_entry_postings WHERE schema_id = $1 AND period_id = $2 ORDER BY booked_on, id")
        .bind(schema).bind(selected.map(|period| period.id)).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
    for id in ids {
        result
            .postings
            .push(storage::posting(connection, schema, id).await?);
    }
    let ids: Vec<i64> = sqlx::query_scalar("SELECT id FROM single_entry_obligations WHERE schema_id = $1 AND ($2::DATE IS NULL OR issued_on <= $2) ORDER BY issued_on, id")
        .bind(schema).bind(as_of.map(|date| date.to_sqlx())).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
    for id in ids {
        result
            .obligations
            .push(storage::obligation(connection, schema, id, as_of).await?);
    }
    let ids: Vec<i64> = sqlx::query_scalar("SELECT id FROM single_entry_register_items WHERE schema_id = $1 ORDER BY class_id, reference, id")
        .bind(schema).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
    for id in ids {
        result
            .register_items
            .push(storage::register_item(connection, schema, id, as_of).await?);
    }
    if let Some(period) = selected {
        result.inventory_counts = super::inventory::counts(connection, schema, period.id).await?;
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
