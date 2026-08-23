use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use rust_decimal::Decimal;
use sqlx::{PgConnection, PgPool, Postgres, Row, Transaction};
use uuid::Uuid;

use super::{
    ConversionRate, CustomRateObservation, EcbCurrency, EcbError, FromPivotConversion,
    IntoPivotConversion, OfficialRateObservation, PostedValueReference, PostingConversion,
    required_publication_date,
};

pub async fn save_conversion_evidence(
    pool: &PgPool,
    posted_value: &PostedValueReference,
    conversion: &IntoPivotConversion,
    selected_by_user_id: Uuid,
) -> Result<i64, EcbError> {
    let mut connection = pool.acquire().await?;
    save_conversion_evidence_on_connection(
        &mut connection,
        posted_value,
        conversion,
        None,
        selected_by_user_id,
    )
    .await
}

pub async fn save_conversion_evidence_in_transaction(
    transaction: &mut Transaction<'_, Postgres>,
    posted_value: &PostedValueReference,
    conversion: &IntoPivotConversion,
    selected_by_user_id: Uuid,
) -> Result<i64, EcbError> {
    save_conversion_evidence_on_connection(
        &mut **transaction,
        posted_value,
        conversion,
        None,
        selected_by_user_id,
    )
    .await
}

/// Save the evidence for a full posting-line conversion, which may be one hop
/// (almost always: the profile keeps euro books, or the original currency was
/// already the profile's native currency and needed only the euro-to-native leg)
/// or two chained hops (the original currency and the native currency are both
/// something other than EUR). A two-hop conversion writes two evidence rows, the
/// second pointing back at the first through `derived_from_evidence_id`, and
/// returns the id of the second: the one row that actually holds the amount which
/// was posted.
pub async fn save_posting_conversion_evidence_in_transaction(
    transaction: &mut Transaction<'_, Postgres>,
    posted_value: &PostedValueReference,
    conversion: &PostingConversion,
    selected_by_user_id: Uuid,
) -> Result<i64, EcbError> {
    match (conversion.into_pivot(), conversion.from_pivot()) {
        (Some(to_eur), None) => {
            save_conversion_evidence_on_connection(
                &mut **transaction,
                posted_value,
                to_eur,
                conversion.policy_id(),
                selected_by_user_id,
            )
            .await
        }
        (None, Some(from_eur)) => {
            save_native_conversion_evidence_on_connection(
                &mut **transaction,
                posted_value,
                from_eur,
                None,
                conversion.policy_id(),
                selected_by_user_id,
            )
            .await
        }
        (Some(to_eur), Some(from_eur)) => {
            let first_leg_id = save_conversion_evidence_on_connection(
                &mut **transaction,
                posted_value,
                to_eur,
                conversion.policy_id(),
                selected_by_user_id,
            )
            .await?;
            save_native_conversion_evidence_on_connection(
                &mut **transaction,
                posted_value,
                from_eur,
                Some(first_leg_id),
                conversion.policy_id(),
                selected_by_user_id,
            )
            .await
        }
        (None, None) => Err(EcbError::InvalidEvidence(
            "a posting conversion with no hops has nothing to evidence".to_string(),
        )),
    }
}

struct EvidenceRow<'a> {
    original_amount: Decimal,
    original_currency: &'a str,
    converted_amount: Decimal,
    converted_currency: &'a str,
    pivot_currency: &'a str,
    policy_source_id: Option<&'static str>,
    observation_source_id: Option<&'static str>,
    rate_source_policy_id: Option<i64>,
    conversion_context: &'static str,
    conversion_basis_date: Date,
    determination_method: &'static str,
    rounding_method: &'static str,
    rate_date: Option<Date>,
    units_per_pivot: Option<Decimal>,
    rate_observation_id: Option<i64>,
    observation_hash: Option<&'a str>,
    source_payload_hash: Option<&'a str>,
    rate_fetched_at: Option<jiff::Timestamp>,
    source_import_batch_id: Option<i64>,
    source_endpoint: Option<&'a str>,
    custom_rate_table_definition_id: Option<i64>,
    custom_rate_record_id: Option<i64>,
    custom_rate_row_revision: Option<i64>,
    custom_rate_note: Option<&'a str>,
    selection_reason: &'a str,
    derived_from_evidence_id: Option<i64>,
}

async fn insert_evidence_row(
    connection: &mut PgConnection,
    posted_value: &PostedValueReference,
    row: EvidenceRow<'_>,
    selected_by_user_id: Uuid,
) -> Result<i64, EcbError> {
    let inserted = sqlx::query(
        r#"INSERT INTO ecb_conversion_evidence (
               table_definition_id, record_id, row_revision, column_physical_name,
               original_amount, original_currency, converted_amount, converted_currency,
               pivot_currency, policy_source_id, observation_source_id,
               rate_source_policy_id,
               conversion_context, conversion_basis_date, determination_method,
               rounding_method, rate_date, units_per_pivot, rate_observation_id,
               observation_hash, source_payload_hash, rate_fetched_at,
               source_import_batch_id, source_endpoint,
               custom_rate_table_definition_id, custom_rate_record_id,
               custom_rate_row_revision, custom_rate_note, selection_reason,
               selected_by_user_id, derived_from_evidence_id
           )
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14,
                   $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26,
                   $27, $28, $29, $30, $31)
           RETURNING id"#,
    )
    .bind(posted_value.table_definition_id)
    .bind(posted_value.record_id)
    .bind(posted_value.row_revision)
    .bind(&posted_value.column_physical_name)
    .bind(row.original_amount)
    .bind(row.original_currency)
    .bind(row.converted_amount)
    .bind(row.converted_currency)
    .bind(row.pivot_currency)
    .bind(row.policy_source_id)
    .bind(row.observation_source_id)
    .bind(row.rate_source_policy_id)
    .bind(row.conversion_context)
    .bind(row.conversion_basis_date.to_sqlx())
    .bind(row.determination_method)
    .bind(row.rounding_method)
    .bind(row.rate_date.map(|date| date.to_sqlx()))
    .bind(row.units_per_pivot)
    .bind(row.rate_observation_id)
    .bind(row.observation_hash)
    .bind(row.source_payload_hash)
    .bind(row.rate_fetched_at.map(|timestamp| timestamp.to_sqlx()))
    .bind(row.source_import_batch_id)
    .bind(row.source_endpoint)
    .bind(row.custom_rate_table_definition_id)
    .bind(row.custom_rate_record_id)
    .bind(row.custom_rate_row_revision)
    .bind(row.custom_rate_note)
    .bind(row.selection_reason)
    .bind(selected_by_user_id)
    .bind(row.derived_from_evidence_id)
    .fetch_one(&mut *connection)
    .await?;
    inserted.try_get("id").map_err(EcbError::from)
}

/// A journal line amount is money too, but the accounting bundle declares it as a
/// plain NUMERIC system column rather than a user-configurable MONEY column.
async fn require_money_column(
    connection: &mut PgConnection,
    posted_value: &PostedValueReference,
) -> Result<(), EcbError> {
    if posted_value.record_id <= 0 {
        return Err(EcbError::InvalidEvidence(
            "record ID must be greater than zero".to_string(),
        ));
    }
    if posted_value.row_revision <= 0 {
        return Err(EcbError::InvalidEvidence(
            "row revision must be greater than zero".to_string(),
        ));
    }
    if posted_value.column_physical_name.trim().is_empty() {
        return Err(EcbError::InvalidEvidence(
            "column physical name cannot be empty".to_string(),
        ));
    }
    let column_holds_money = sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS (
               SELECT 1
               FROM table_definition_columns column_definition
               JOIN table_definitions definition
                 ON definition.id = column_definition.table_definition_id
               WHERE definition.id = $1
                 AND definition.deleted = FALSE
                 AND column_definition.physical_name = $2
                 AND (
                     LOWER(column_definition.field_type) = 'money'
                     OR (definition.table_kind = 'system'
                         AND definition.table_name = 'journal_lines'
                         AND column_definition.physical_name = 'amount')
                 )
           )"#,
    )
    .bind(posted_value.table_definition_id)
    .bind(&posted_value.column_physical_name)
    .fetch_one(&mut *connection)
    .await?;
    if !column_holds_money {
        return Err(EcbError::InvalidEvidence(
            "evidence target must be an existing money column".to_string(),
        ));
    }
    Ok(())
}

/// Resolve and verify the immutable policy version that governed this value on
/// its conversion basis date. Posting normally supplies the already-resolved ID,
/// while the standalone evidence API reaches the same answer from the value's
/// table. Keeping this check here prevents either call path from writing an
/// unpinned rate or associating evidence with another profile's policy.
async fn require_rate_source_policy(
    connection: &mut PgConnection,
    posted_value: &PostedValueReference,
    policy_source_id: Option<&str>,
    pivot_currency: EcbCurrency,
    conversion_basis_date: Date,
    supplied_policy_id: Option<i64>,
) -> Result<Option<i64>, EcbError> {
    let Some(policy_source_id) = policy_source_id else {
        if supplied_policy_id.is_some() {
            return Err(EcbError::InvalidEvidence(
                "same-currency evidence must not reference a rate-source policy".to_string(),
            ));
        }
        return Ok(None);
    };

    let policy = sqlx::query_as::<_, (i64, String, String)>(
        r#"SELECT policy.id, policy.source_id, policy.pivot_currency
           FROM table_definitions definition
           JOIN profile_rate_source_policy policy
             ON policy.schema_id = definition.schema_id
           WHERE definition.id = $1
             AND policy.effective_from <= $2
           ORDER BY policy.effective_from DESC
           LIMIT 1"#,
    )
    .bind(posted_value.table_definition_id)
    .bind(conversion_basis_date.to_sqlx())
    .fetch_optional(&mut *connection)
    .await?
    .ok_or_else(|| {
        EcbError::InvalidEvidence(
            "the evidence target has no effective rate-source policy".to_string(),
        )
    })?;

    if supplied_policy_id.is_some_and(|id| id != policy.0)
        || policy.1 != policy_source_id
        || policy.2 != pivot_currency.code()
    {
        return Err(EcbError::InvalidEvidence(
            "conversion does not match the target profile's effective rate-source policy"
                .to_string(),
        ));
    }
    Ok(Some(policy.0))
}

async fn save_conversion_evidence_on_connection(
    connection: &mut PgConnection,
    posted_value: &PostedValueReference,
    conversion: &IntoPivotConversion,
    rate_source_policy_id: Option<i64>,
    selected_by_user_id: Uuid,
) -> Result<i64, EcbError> {
    require_money_column(connection, posted_value).await?;
    validate_conversion(connection, conversion).await?;
    let rate_source_policy_id = require_rate_source_policy(
        connection,
        posted_value,
        conversion.policy_source_id(),
        conversion.pivot_currency(),
        conversion.context().conversion_basis_date(),
        rate_source_policy_id,
    )
    .await?;

    let official = conversion.rate_observation();
    let rate_observation_id = official.map(|observation| observation.observation_id);
    // The custom row stays editable after posting, so the figures that were actually
    // applied are copied into evidence and the identifiers below only say where to find
    // what the user typed.
    let custom = conversion.custom_rate();
    insert_evidence_row(
        connection,
        posted_value,
        EvidenceRow {
            original_amount: *conversion.original_money().amount(),
            original_currency: conversion.original_currency().code(),
            converted_amount: *conversion.pivot_money().amount(),
            converted_currency: conversion.pivot_currency().code(),
            pivot_currency: conversion.pivot_currency().code(),
            policy_source_id: conversion.policy_source_id(),
            observation_source_id: conversion.observation_source_id(),
            rate_source_policy_id,
            conversion_context: conversion.context().database_name(),
            conversion_basis_date: conversion.context().conversion_basis_date(),
            determination_method: conversion.determination_method(),
            rounding_method: conversion.rounding_method(),
            rate_date: conversion.rate_date(),
            units_per_pivot: conversion.units_per_pivot(),
            rate_observation_id,
            observation_hash: official.map(|value| value.observation_hash.as_str()),
            source_payload_hash: official.map(|value| value.source_payload_hash.as_str()),
            rate_fetched_at: official.map(|value| value.fetched_at),
            source_import_batch_id: official.and_then(|value| value.import_batch_id),
            source_endpoint: official.map(|value| value.source_endpoint.as_str()),
            custom_rate_table_definition_id: custom.map(|custom| custom.table_definition_id),
            custom_rate_record_id: custom.map(|custom| custom.record_id),
            custom_rate_row_revision: custom.map(|custom| custom.row_revision),
            custom_rate_note: custom.map(|custom| custom.note.as_str()),
            selection_reason: conversion.selection_reason(),
            derived_from_evidence_id: None,
        },
        selected_by_user_id,
    )
    .await
}

/// Save the evidence for the euro-to-native-currency leg of a conversion.
/// `derived_from_evidence_id` names the original-currency-to-euro leg's evidence row
/// when this conversion was two hops, or is `None` when the original amount was
/// already in euros and this is the only hop.
async fn save_native_conversion_evidence_on_connection(
    connection: &mut PgConnection,
    posted_value: &PostedValueReference,
    conversion: &FromPivotConversion,
    derived_from_evidence_id: Option<i64>,
    rate_source_policy_id: Option<i64>,
    selected_by_user_id: Uuid,
) -> Result<i64, EcbError> {
    require_money_column(connection, posted_value).await?;
    validate_native_conversion(connection, conversion).await?;
    let rate_source_policy_id = require_rate_source_policy(
        connection,
        posted_value,
        conversion.policy_source_id(),
        conversion.pivot_currency(),
        conversion.context().conversion_basis_date(),
        rate_source_policy_id,
    )
    .await?;

    let official = conversion.rate_observation();
    let rate_observation_id = official.map(|observation| observation.observation_id);
    let custom = conversion.custom_rate();
    insert_evidence_row(
        connection,
        posted_value,
        EvidenceRow {
            original_amount: *conversion.pivot_money().amount(),
            original_currency: conversion.pivot_currency().code(),
            converted_amount: *conversion.native_money().amount(),
            converted_currency: conversion.native_currency().code(),
            pivot_currency: conversion.pivot_currency().code(),
            policy_source_id: conversion.policy_source_id(),
            observation_source_id: conversion.observation_source_id(),
            rate_source_policy_id,
            conversion_context: conversion.context().database_name(),
            conversion_basis_date: conversion.context().conversion_basis_date(),
            determination_method: conversion.determination_method(),
            rounding_method: conversion.rounding_method(),
            rate_date: conversion.rate_date(),
            units_per_pivot: conversion.units_per_pivot(),
            rate_observation_id,
            observation_hash: official.map(|value| value.observation_hash.as_str()),
            source_payload_hash: official.map(|value| value.source_payload_hash.as_str()),
            rate_fetched_at: official.map(|value| value.fetched_at),
            source_import_batch_id: official.and_then(|value| value.import_batch_id),
            source_endpoint: official.map(|value| value.source_endpoint.as_str()),
            custom_rate_table_definition_id: custom.map(|custom| custom.table_definition_id),
            custom_rate_record_id: custom.map(|custom| custom.record_id),
            custom_rate_row_revision: custom.map(|custom| custom.row_revision),
            custom_rate_note: custom.map(|custom| custom.note.as_str()),
            selection_reason: conversion.selection_reason(),
            derived_from_evidence_id,
        },
        selected_by_user_id,
    )
    .await
}

/// A hand-entered rate is checked against the arithmetic and the calendar, not against
/// the stored row. The row is user-editable by design, so re-reading it here would let a
/// later edit invalidate evidence for a posting that already happened; the applied
/// figures travel with the conversion instead.
fn validate_custom_conversion(
    conversion: &IntoPivotConversion,
    custom: &CustomRateObservation,
) -> Result<(), EcbError> {
    if conversion.original_currency().is_eur() || conversion.original_currency() != custom.currency
    {
        return Err(EcbError::InvalidEvidence(
            "conversion currency must match its custom rate".to_string(),
        ));
    }
    if custom.table_definition_id <= 0 || custom.record_id <= 0 || custom.row_revision <= 0 {
        return Err(EcbError::InvalidEvidence(
            "custom rate must identify a stored row".to_string(),
        ));
    }
    let expected_eur_amount = conversion.original_currency().checked_money_into_pivot(
        conversion.original_money(),
        EcbCurrency::eur(),
        custom.units_per_pivot,
    )?;
    if conversion.pivot_money() != expected_eur_amount {
        return Err(EcbError::InvalidEvidence(
            "EUR amount does not match the custom rate".to_string(),
        ));
    }
    // Exactly the publication date the context is entitled to, never a nearby one.
    if custom.rate_date != required_publication_date(conversion.context())? {
        return Err(EcbError::InvalidEvidence(
            "custom rate date is not the publication date required by the conversion context"
                .to_string(),
        ));
    }
    Ok(())
}

fn validate_native_custom_conversion(
    conversion: &FromPivotConversion,
    custom: &CustomRateObservation,
) -> Result<(), EcbError> {
    if conversion.native_currency().is_eur() || conversion.native_currency() != custom.currency {
        return Err(EcbError::InvalidEvidence(
            "conversion currency must match its custom rate".to_string(),
        ));
    }
    if custom.table_definition_id <= 0 || custom.record_id <= 0 || custom.row_revision <= 0 {
        return Err(EcbError::InvalidEvidence(
            "custom rate must identify a stored row".to_string(),
        ));
    }
    let expected_native_amount = conversion.native_currency().checked_money_from_pivot(
        conversion.pivot_money(),
        EcbCurrency::eur(),
        custom.units_per_pivot,
    )?;
    if conversion.native_money() != expected_native_amount {
        return Err(EcbError::InvalidEvidence(
            "native-currency amount does not match the custom rate".to_string(),
        ));
    }
    if custom.rate_date != required_publication_date(conversion.context())? {
        return Err(EcbError::InvalidEvidence(
            "custom rate date is not the publication date required by the conversion context"
                .to_string(),
        ));
    }
    Ok(())
}

async fn validate_conversion(
    connection: &mut PgConnection,
    conversion: &IntoPivotConversion,
) -> Result<(), EcbError> {
    let observation = match conversion.rate() {
        ConversionRate::AlreadySameCurrency => {
            if !conversion.original_currency().is_eur()
                || conversion.original_money() != conversion.pivot_money()
            {
                return Err(EcbError::InvalidEvidence(
                    "a conversion without a rate must be unchanged EUR".to_string(),
                ));
            }
            return Ok(());
        }
        ConversionRate::Custom(custom) => return validate_custom_conversion(conversion, custom),
        ConversionRate::Manual(manual) => {
            if conversion.original_currency().is_eur() {
                return Err(EcbError::InvalidEvidence(
                    "a manual rate cannot be attached to EUR input".to_string(),
                ));
            }
            if manual.units_per_pivot <= rust_decimal::Decimal::ZERO {
                return Err(EcbError::InvalidEvidence(
                    "manual rate must be greater than zero".to_string(),
                ));
            }
            if conversion.selection_reason().trim().is_empty() {
                return Err(EcbError::InvalidEvidence(
                    "manual rate must record a reason".to_string(),
                ));
            }
            if manual.rate_date != required_publication_date(conversion.context())? {
                return Err(EcbError::InvalidEvidence(
                    "manual rate date does not match its conversion context".to_string(),
                ));
            }
            let expected_eur_amount = conversion.original_currency().checked_money_into_pivot(
                conversion.original_money(),
                EcbCurrency::eur(),
                manual.units_per_pivot,
            )?;
            if conversion.pivot_money() != expected_eur_amount {
                return Err(EcbError::InvalidEvidence(
                    "EUR amount does not match the manual rate".to_string(),
                ));
            }
            return Ok(());
        }
        ConversionRate::Official(observation) => observation,
    };

    if conversion.pivot_currency() != observation.quote.pivot_currency
        || conversion.original_currency() != observation.quote.foreign_currency
    {
        return Err(EcbError::InvalidEvidence(
            "conversion currencies must match the official quote".to_string(),
        ));
    }
    let expected_pivot_amount = conversion.original_currency().checked_money_into_pivot(
        conversion.original_money(),
        observation.quote.pivot_currency,
        observation.quote.units_per_pivot,
    )?;
    if conversion.pivot_money() != expected_pivot_amount {
        return Err(EcbError::InvalidEvidence(
            "pivot amount does not match the official rate".to_string(),
        ));
    }
    super::rate_source::validate_official_rate_observation(
        connection,
        observation,
        conversion.context(),
    )
    .await
}

async fn validate_native_conversion(
    connection: &mut PgConnection,
    conversion: &FromPivotConversion,
) -> Result<(), EcbError> {
    let observation = match conversion.rate() {
        ConversionRate::AlreadySameCurrency => {
            return Err(EcbError::InvalidEvidence(
                "a euro-to-native-currency conversion always applies a rate".to_string(),
            ));
        }
        ConversionRate::Custom(custom) => {
            return validate_native_custom_conversion(conversion, custom);
        }
        ConversionRate::Manual(manual) => {
            if conversion.native_currency().is_eur() {
                return Err(EcbError::InvalidEvidence(
                    "a manual rate cannot produce EUR output".to_string(),
                ));
            }
            if manual.units_per_pivot <= rust_decimal::Decimal::ZERO {
                return Err(EcbError::InvalidEvidence(
                    "manual rate must be greater than zero".to_string(),
                ));
            }
            if conversion.selection_reason().trim().is_empty() {
                return Err(EcbError::InvalidEvidence(
                    "manual rate must record a reason".to_string(),
                ));
            }
            if manual.rate_date != required_publication_date(conversion.context())? {
                return Err(EcbError::InvalidEvidence(
                    "manual rate date does not match its conversion context".to_string(),
                ));
            }
            let expected_native_amount = conversion.native_currency().checked_money_from_pivot(
                conversion.pivot_money(),
                EcbCurrency::eur(),
                manual.units_per_pivot,
            )?;
            if conversion.native_money() != expected_native_amount {
                return Err(EcbError::InvalidEvidence(
                    "native-currency amount does not match the manual rate".to_string(),
                ));
            }
            return Ok(());
        }
        ConversionRate::Official(observation) => observation,
    };

    if conversion.pivot_currency() != observation.quote.pivot_currency
        || conversion.native_currency() != observation.quote.foreign_currency
    {
        return Err(EcbError::InvalidEvidence(
            "conversion currencies must match the official quote".to_string(),
        ));
    }
    let expected_native_amount = conversion.native_currency().checked_money_from_pivot(
        conversion.pivot_money(),
        observation.quote.pivot_currency,
        observation.quote.units_per_pivot,
    )?;
    if conversion.native_money() != expected_native_amount {
        return Err(EcbError::InvalidEvidence(
            "native-currency amount does not match the official rate".to_string(),
        ));
    }
    super::rate_source::validate_official_rate_observation(
        connection,
        observation,
        conversion.context(),
    )
    .await
}

pub(crate) async fn validate_stored_ecb_observation(
    connection: &mut PgConnection,
    observation: &OfficialRateObservation,
    context: super::EcbConversionContext,
) -> Result<(), EcbError> {
    if observation.quote.pivot_currency != EcbCurrency::eur() {
        return Err(EcbError::InvalidEvidence(
            "ECB official evidence must use EUR as its pivot".to_string(),
        ));
    }
    let conversion_basis_date = context.conversion_basis_date();
    let rate_date_is_valid = match context {
        super::EcbConversionContext::OrdinaryTransaction { .. } => {
            observation.rate_date < conversion_basis_date
        }
        super::EcbConversionContext::FinancialStatement { .. } => {
            observation.rate_date <= conversion_basis_date
        }
        super::EcbConversionContext::SpecificPublicationDate {
            publication_date, ..
        } => observation.rate_date == publication_date,
        super::EcbConversionContext::ManualRate { .. } => false,
    };
    if !rate_date_is_valid {
        return Err(EcbError::InvalidEvidence(
            "ECB observation date is not valid for the conversion context".to_string(),
        ));
    }

    let stored = sqlx::query(
        r#"SELECT observation.rate_date, observation.currency,
                  observation.units_per_eur, observation.fetched_at,
                  observation.source_payload_hash, observation.observation_hash,
                  observation.import_batch_id, batch.status AS batch_status,
                  batch.source_payload_hash AS batch_payload_hash,
                  batch.requested_from, batch.requested_through,
                  batch.started_at, batch.completed_at, batch.endpoint
           FROM ecb_reference_rate_observations observation
           JOIN ecb_import_batches batch ON batch.id = observation.import_batch_id
           WHERE observation.id = $1"#,
    )
    .bind(observation.observation_id)
    .fetch_optional(&mut *connection)
    .await?
    .ok_or_else(|| {
        EcbError::InvalidEvidence(format!(
            "ECB observation {} does not exist",
            observation.observation_id
        ))
    })?;
    let stored_currency = stored.try_get::<String, _>("currency")?;
    if stored.try_get::<jiff_sqlx::Date, _>("rate_date")?.to_jiff() != observation.rate_date
        || stored_currency != observation.quote.foreign_currency.code()
        || stored.try_get::<rust_decimal::Decimal, _>("units_per_eur")?
            != observation.quote.units_per_pivot
        || stored
            .try_get::<jiff_sqlx::Timestamp, _>("fetched_at")?
            .to_jiff()
            != observation.fetched_at
        || stored.try_get::<String, _>("source_payload_hash")? != observation.source_payload_hash
        || stored.try_get::<String, _>("observation_hash")? != observation.observation_hash
        || Some(stored.try_get::<i64, _>("import_batch_id")?) != observation.import_batch_id
    {
        return Err(EcbError::InvalidEvidence(
            "ECB observation does not match the stored immutable observation".to_string(),
        ));
    }
    let batch_completed_at = stored
        .try_get::<Option<jiff_sqlx::Timestamp>, _>("completed_at")?
        .map(|timestamp| timestamp.to_jiff())
        .ok_or_else(|| {
            EcbError::InvalidEvidence("ECB observation import batch is not completed".to_string())
        })?;
    if stored.try_get::<String, _>("batch_status")? != "succeeded"
        || stored.try_get::<Option<String>, _>("batch_payload_hash")?
            != Some(observation.source_payload_hash.clone())
        || observation.rate_date
            < stored
                .try_get::<jiff_sqlx::Date, _>("requested_from")?
                .to_jiff()
        || observation.rate_date
            > stored
                .try_get::<jiff_sqlx::Date, _>("requested_through")?
                .to_jiff()
        || observation.fetched_at
            < stored
                .try_get::<jiff_sqlx::Timestamp, _>("started_at")?
                .to_jiff()
        || observation.fetched_at > batch_completed_at
    {
        return Err(EcbError::InvalidEvidence(
            "ECB observation does not belong to a consistent successful import batch".to_string(),
        ));
    }
    if stored.try_get::<String, _>("endpoint")? != observation.source_endpoint {
        return Err(EcbError::InvalidEvidence(
            "ECB observation endpoint does not match its immutable import batch".to_string(),
        ));
    }
    Ok(())
}
