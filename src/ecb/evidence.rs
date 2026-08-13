use jiff_sqlx::ToSqlx;
use sqlx::{PgConnection, PgPool, Postgres, Row, Transaction};
use uuid::Uuid;

use super::{
    ConversionRate, CustomRateObservation, EcbError, EurConversion, PostedValueReference,
    required_publication_date,
};

pub async fn save_conversion_evidence(
    pool: &PgPool,
    posted_value: &PostedValueReference,
    conversion: &EurConversion,
) -> Result<i64, EcbError> {
    let mut connection = pool.acquire().await?;
    save_conversion_evidence_on_connection(&mut connection, posted_value, conversion, None).await
}

pub async fn save_conversion_evidence_in_transaction(
    transaction: &mut Transaction<'_, Postgres>,
    posted_value: &PostedValueReference,
    conversion: &EurConversion,
) -> Result<i64, EcbError> {
    save_conversion_evidence_on_connection(&mut **transaction, posted_value, conversion, None).await
}

pub async fn save_conversion_evidence_for_actor_in_transaction(
    transaction: &mut Transaction<'_, Postgres>,
    posted_value: &PostedValueReference,
    conversion: &EurConversion,
    selected_by_user_id: Uuid,
) -> Result<i64, EcbError> {
    save_conversion_evidence_on_connection(
        &mut **transaction,
        posted_value,
        conversion,
        Some(selected_by_user_id),
    )
    .await
}

async fn save_conversion_evidence_on_connection(
    connection: &mut PgConnection,
    posted_value: &PostedValueReference,
    conversion: &EurConversion,
    selected_by_user_id: Option<Uuid>,
) -> Result<i64, EcbError> {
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
    // A journal line amount is money too, but the accounting bundle declares it as a
    // plain NUMERIC system column rather than a user-configurable MONEY column.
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

    validate_conversion(connection, conversion).await?;

    let rate_observation_id = conversion
        .rate_observation()
        .map(|observation| observation.id);
    // The custom row stays editable after posting, so the figures that were actually
    // applied are copied into evidence and the identifiers below only say where to find
    // what the user typed.
    let custom = conversion.custom_rate();
    let row = sqlx::query(
        r#"INSERT INTO ecb_conversion_evidence (
               table_definition_id, record_id, row_revision, column_physical_name,
               original_amount, original_currency, eur_amount,
               conversion_context, conversion_basis_date, determination_method,
               rounding_method, rate_date, units_per_eur, rate_observation_id,
               custom_rate_table_definition_id, custom_rate_record_id,
               custom_rate_row_revision, custom_rate_note, selection_reason,
               selected_by_user_id
           )
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14,
                   $15, $16, $17, $18, $19, $20)
           RETURNING id"#,
    )
    .bind(posted_value.table_definition_id)
    .bind(posted_value.record_id)
    .bind(posted_value.row_revision)
    .bind(&posted_value.column_physical_name)
    .bind(*conversion.original_money().amount())
    .bind(conversion.original_currency().code())
    .bind(*conversion.eur_money().amount())
    .bind(conversion.context().database_name())
    .bind(conversion.context().conversion_basis_date().to_sqlx())
    .bind(conversion.determination_method())
    .bind(conversion.rounding_method())
    .bind(conversion.rate_date().map(|date| date.to_sqlx()))
    .bind(conversion.units_per_eur())
    .bind(rate_observation_id)
    .bind(custom.map(|custom| custom.table_definition_id))
    .bind(custom.map(|custom| custom.record_id))
    .bind(custom.map(|custom| custom.row_revision))
    .bind(custom.map(|custom| custom.note.as_str()))
    .bind(conversion.selection_reason())
    .bind(selected_by_user_id)
    .fetch_one(&mut *connection)
    .await?;
    row.try_get("id").map_err(EcbError::from)
}

/// A hand-entered rate is checked against the arithmetic and the calendar, not against
/// the stored row. The row is user-editable by design, so re-reading it here would let a
/// later edit invalidate evidence for a posting that already happened; the applied
/// figures travel with the conversion instead.
fn validate_custom_conversion(
    conversion: &EurConversion,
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
    let expected_eur_amount = conversion
        .original_currency()
        .checked_eur_money(conversion.original_money(), custom.units_per_eur)?;
    if conversion.eur_money() != expected_eur_amount {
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

async fn validate_conversion(
    connection: &mut PgConnection,
    conversion: &EurConversion,
) -> Result<(), EcbError> {
    let observation = match conversion.rate() {
        ConversionRate::AlreadyEur => {
            if !conversion.original_currency().is_eur()
                || conversion.original_money() != conversion.eur_money()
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
            if manual.units_per_eur <= rust_decimal::Decimal::ZERO {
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
            let expected_eur_amount = conversion
                .original_currency()
                .checked_eur_money(conversion.original_money(), manual.units_per_eur)?;
            if conversion.eur_money() != expected_eur_amount {
                return Err(EcbError::InvalidEvidence(
                    "EUR amount does not match the manual rate".to_string(),
                ));
            }
            return Ok(());
        }
        ConversionRate::Ecb(observation) => observation,
    };

    if conversion.original_currency().is_eur()
        || conversion.original_currency() != observation.currency
    {
        return Err(EcbError::InvalidEvidence(
            "conversion currency must match its ECB observation".to_string(),
        ));
    }
    let expected_eur_amount = conversion
        .original_currency()
        .checked_eur_money(conversion.original_money(), observation.units_per_eur)?;
    if conversion.eur_money() != expected_eur_amount {
        return Err(EcbError::InvalidEvidence(
            "EUR amount does not match the ECB rate".to_string(),
        ));
    }
    let conversion_basis_date = conversion.context().conversion_basis_date();
    let rate_date_is_valid = match conversion.context() {
        super::EcbConversionContext::OrdinaryTransaction { .. } => {
            observation.rate_date < conversion_basis_date
        }
        super::EcbConversionContext::FinancialStatement { .. }
        | super::EcbConversionContext::DecisiveDate { .. } => {
            observation.rate_date <= conversion_basis_date
        }
        super::EcbConversionContext::SpecificPublicationDate {
            publication_date,
            ..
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
                  batch.started_at, batch.completed_at
           FROM ecb_reference_rate_observations observation
           JOIN ecb_import_batches batch ON batch.id = observation.import_batch_id
           WHERE observation.id = $1"#,
    )
    .bind(observation.id)
    .fetch_optional(&mut *connection)
    .await?
    .ok_or_else(|| {
        EcbError::InvalidEvidence(format!("ECB observation {} does not exist", observation.id))
    })?;
    let stored_currency = stored.try_get::<String, _>("currency")?;
    if stored.try_get::<jiff_sqlx::Date, _>("rate_date")?.to_jiff() != observation.rate_date
        || stored_currency != observation.currency.code()
        || stored.try_get::<rust_decimal::Decimal, _>("units_per_eur")? != observation.units_per_eur
        || stored
            .try_get::<jiff_sqlx::Timestamp, _>("fetched_at")?
            .to_jiff()
            != observation.fetched_at
        || stored.try_get::<String, _>("source_payload_hash")? != observation.source_payload_hash
        || stored.try_get::<String, _>("observation_hash")? != observation.observation_hash
        || stored.try_get::<i64, _>("import_batch_id")? != observation.import_batch_id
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
    Ok(())
}
