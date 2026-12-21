//! Per-profile currency sources, edited as ordinary catalog rows.
//!
//! Each active row enables one direct source for one foreign currency. A currency
//! with active rows always has exactly one default: the first source becomes the
//! default, marking another source as default releases the previous one, and the
//! default cannot be removed while other sources for its currency remain.

use common::field_type::{FieldType, ExchangeRatesField};
use sqlx::{PgConnection, Postgres, Transaction};
use tonic::Status;

use crate::capabilities::contracts::{RowContext, RowInput, RowMutation, RowPhase};
use crate::catalog::module_tables::exposure::ExposedTable;
use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::row_data::PhysicalRow;
use crate::column_types::registry::ColumnTypeSpec;
use crate::column_types::storage::Storage;

use super::CurrencyCode;

pub(crate) const TABLE: &str = "rate_sources";
const ACTIVE_SOURCE_INDEX: &str = "currency_rate_sources_active_source";
const ACTIVE_DEFAULT_INDEX: &str = "currency_rate_sources_active_default";

pub(super) const COLUMN_TYPES: &[ColumnTypeSpec] = &[
    ColumnTypeSpec::declarable(FieldType::ExchangeRates(ExchangeRatesField::Rate)),
    ColumnTypeSpec::generated(FieldType::ExchangeRates(ExchangeRatesField::Source)),
    ColumnTypeSpec::generated(FieldType::ExchangeRates(ExchangeRatesField::RateMode)),
    ColumnTypeSpec::generated(FieldType::ExchangeRates(ExchangeRatesField::Currency)),
];

pub(super) fn storage_type(field_type: &FieldType) -> Option<Storage> {
    let FieldType::ExchangeRates(kind) = field_type else {
        return None;
    };
    match kind {
        ExchangeRatesField::Rate => Some(Storage::BigInt),
        ExchangeRatesField::Source | ExchangeRatesField::Currency | ExchangeRatesField::RateMode => Some(Storage::Text),
    }
}

pub(super) fn declaration() -> ExposedTable {
    ExposedTable::shared(TABLE)
        .setup()
        .columns(["foreign_currency", "source_id", "is_default"])
        .catalog_managed()
        .logical_type("foreign_currency", ExchangeRatesField::Currency)
        .logical_type("source_id", ExchangeRatesField::Source)
        .display_columns(["foreign_currency", "source_id"])
}

pub(super) fn storage_error(error: &sqlx::Error) -> Option<Status> {
    let error = error.as_database_error()?;
    if error.code().as_deref() != Some("23505") {
        return None;
    }
    match error.constraint()? {
        ACTIVE_SOURCE_INDEX => Some(crate::i18n::status(
            tonic::Code::AlreadyExists,
            "server-9b2f61d0c3a7",
        )),
        ACTIVE_DEFAULT_INDEX => Some(crate::i18n::status(
            tonic::Code::AlreadyExists,
            "server-e07c5a19f4b2",
        )),
        _ => None,
    }
}

/// Serializes source edits of one profile, so the default checks below see
/// every committed change for that profile.
async fn lock(connection: &mut PgConnection, schema_id: i64) -> Result<(), Status> {
    sqlx::query!(
        "SELECT pg_advisory_xact_lock(hashtextextended('exchange-rate-sources:' || $1::TEXT, 0))",
        schema_id.to_string(),
    )
    .fetch_one(connection)
    .await
    .map_err(crate::error::internal)?;
    Ok(())
}

/// The first source of a currency becomes its default. An insert is promoted
/// even when it asked for a non-default row; an update only when it left the
/// flag unchanged.
pub(super) async fn prepare_write<O>(
    tx: &mut Transaction<'_, Postgres>,
    input: &mut RowInput<'_, O>,
) -> Result<(), Status> {
    if input.table.table_name != TABLE {
        return Ok(());
    }
    lock(&mut **tx, input.table.schema_id).await?;
    let requested = requested_default(input.data);
    let promote = match input.mutation {
        RowMutation::Insert => requested != Some(true),
        RowMutation::Update => requested.is_none(),
        RowMutation::Delete => false,
    };
    if !promote {
        return Ok(());
    }
    let Some(currency) = text(input.data, "foreign_currency") else {
        return Ok(());
    };
    let has_default = sqlx::query_scalar!(
        r#"SELECT EXISTS (SELECT 1 FROM rate_sources
           WHERE schema_id = $1 AND foreign_currency = $2 AND is_default AND deleted = FALSE) AS "exists!""#,
        input.table.schema_id,
        currency,
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    // An insert that left the flag out is not the default when one exists.
    let omitted = matches!(input.mutation, RowMutation::Insert) && requested.is_none();
    if !has_default || omitted {
        input
            .data
            .insert("is_default".to_string(), Cell::Boolean(!has_default));
    }
    Ok(())
}

pub(super) async fn row<O>(
    tx: &mut Transaction<'_, Postgres>,
    phase: RowPhase,
    context: &RowContext<'_, O>,
) -> Result<(), Status> {
    if context.table.table_name != TABLE {
        return Ok(());
    }
    let schema_id = context.table.schema_id;
    match (phase, context.mutation, context.record_id) {
        (RowPhase::BeforeWrite, _, _) => before_write(tx, schema_id, context).await,
        (RowPhase::AfterWrite, RowMutation::Delete, _) => Ok(()),
        (RowPhase::AfterWrite, _, Some(id)) => validate_stored(tx, schema_id, id).await,
        (RowPhase::AfterWrite, _, None) => Err(crate::error::internal(
            "Written currency source has no record ID",
        )),
    }
}

async fn before_write<O>(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    context: &RowContext<'_, O>,
) -> Result<(), Status> {
    lock(&mut **tx, schema_id).await?;
    let stored = match (context.mutation, context.record_id) {
        (RowMutation::Insert, _) | (_, None) => None,
        (_, Some(id)) => Some(
            sqlx::query!(
                "SELECT foreign_currency, is_default FROM rate_sources WHERE schema_id = $1 AND id = $2",
                schema_id,
                id,
            )
            .fetch_one(&mut **tx)
            .await
            .map_err(crate::error::internal)?,
        ),
    };
    let changes = context.changes;
    let currency = changes
        .and_then(|row| text(row, "foreign_currency"))
        .or(stored.as_ref().map(|row| row.foreign_currency.as_str()));
    let is_default = context.mutation != RowMutation::Delete
        && changes
            .and_then(requested_default)
            .or(stored.as_ref().map(|row| row.is_default))
            .unwrap_or(false);
    if let Some(previous) = stored.as_ref().filter(|row| row.is_default) {
        let previous_currency = &previous.foreign_currency;
        if !is_default || currency != Some(previous_currency.as_str()) {
            let others_remain = sqlx::query_scalar!(
                r#"SELECT EXISTS (SELECT 1 FROM rate_sources
                   WHERE schema_id = $1 AND foreign_currency = $2 AND id <> $3 AND deleted = FALSE) AS "exists!""#,
                schema_id,
                previous_currency,
                context.record_id,
            )
            .fetch_one(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
            if others_remain {
                return Err(default_required(previous_currency));
            }
        }
    }
    if let (true, Some(currency)) = (is_default, currency) {
        sqlx::query!(
            r#"UPDATE rate_sources SET is_default = FALSE, row_revision = row_revision + 1
               WHERE schema_id = $1 AND foreign_currency = $2 AND is_default AND deleted = FALSE
                 AND id IS DISTINCT FROM $3"#,
            schema_id,
            currency,
            context.record_id,
        )
        .execute(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    }
    Ok(())
}

async fn validate_stored(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    id: i64,
) -> Result<(), Status> {
    let row = sqlx::query!(
        r#"SELECT binding.foreign_currency, binding.source_id, profile.accounting_currency
           FROM rate_sources binding
           JOIN schemas profile ON profile.id = binding.schema_id
           WHERE binding.schema_id = $1 AND binding.id = $2"#,
        schema_id,
        id,
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let accounting = row.accounting_currency.ok_or_else(|| {
        crate::i18n::status(tonic::Code::FailedPrecondition, "server-62867ef06f8c")
    })?;
    let accounting = CurrencyCode::from_stored_code(&accounting)
        .map_err(|error| crate::error::internal(error.to_string()))?;
    let foreign = CurrencyCode::from_user_input(&row.foreign_currency).map_err(|_| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-c729efccbf2f",
            &[("v0", "foreign_currency".to_string())],
        )
    })?;
    super::settings::prepare_currency_source(accounting, foreign, &row.source_id)?;
    let defaults = sqlx::query_scalar!(
        r#"SELECT COUNT(*) AS "count!" FROM rate_sources
           WHERE schema_id = $1 AND foreign_currency = $2 AND is_default AND deleted = FALSE"#,
        schema_id,
        foreign.code(),
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    if defaults != 1 {
        return Err(default_required(foreign.code()));
    }
    super::settings::ensure_coverage_requested(
        &mut **tx,
        &row.source_id,
        accounting.code(),
        foreign.code(),
    )
    .await
}

fn default_required(currency: &str) -> Status {
    crate::i18n::status_args(
        tonic::Code::FailedPrecondition,
        "server-template-4c1e8a7d2b90",
        &[("v0", currency.to_string())],
    )
}

fn text<'a>(row: &'a PhysicalRow<Cell>, physical: &str) -> Option<&'a str> {
    match row.get(physical)? {
        Cell::Text(value) => Some(value),
        _ => None,
    }
}

fn requested_default(row: &PhysicalRow<Cell>) -> Option<bool> {
    match row.get("is_default")? {
        Cell::Boolean(value) => Some(*value),
        _ => None,
    }
}
