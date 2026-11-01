use jiff_sqlx::ToSqlx;
use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::catalog::shared::table_source::{self, TableSource};
use crate::currency_conversion::{
    ConversionContext, ConversionRecord, ConversionRequest, ConversionResult,
};

pub(crate) const CONVERSIONS: &str = "conversions";
pub(crate) const METADATA: &str = "rate_evidence";

pub(crate) const SYSTEM_TABLES: &[crate::capabilities::contracts::SystemTablePolicy] = &[
    crate::capabilities::contracts::SystemTablePolicy {
        blocks_deactivation: false,
        name: CONVERSIONS,
        access: crate::capabilities::contracts::SystemAccess::Locked,
        write_error: Some("Conversions are recorded by the conversion service"),
        delete_error: Some("Recorded conversions cannot be deleted"),
    },
    crate::capabilities::contracts::SystemTablePolicy {
        blocks_deactivation: false,
        name: METADATA,
        access: crate::capabilities::contracts::SystemAccess::Locked,
        write_error: Some("Conversion metadata is recorded by the conversion service"),
        delete_error: Some("Conversion metadata cannot be deleted"),
    },
];

pub(crate) async fn register(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    profile: &str,
) -> Result<(), Status> {
    for table in super::tables::declarations() {
        crate::catalog::module_tables::registration::register_exposed(
            tx,
            "exchange_rates",
            schema_id,
            profile,
            &table,
        )
        .await?;
    }
    Ok(())
}

pub(crate) async fn source(
    executor: impl sqlx::PgExecutor<'_>,
    profile: &str,
    table: &str,
) -> Result<Option<(i64, TableSource)>, Status> {
    let row = sqlx::query_as::<_, (i64, i64, String, String, serde_json::Value)>(
        "SELECT definition.id, definition.schema_id, owner.name, definition.table_name, binding.storage
         FROM table_definitions definition
         JOIN schemas owner ON owner.id = definition.schema_id
         JOIN table_storage_bindings binding ON binding.table_definition_id = definition.id
         WHERE owner.name = $1 AND definition.table_name = $2 AND definition.deleted = FALSE
           AND binding.owner_module = 'exchange_rates'",
    ).bind(profile).bind(table).fetch_optional(executor).await.map_err(db)?;
    row.map(|(id, schema_id, profile, table, storage)| {
        table_source::from_metadata(schema_id, profile, table, Some(storage))
            .map(|source| (id, source))
    })
    .transpose()
}

pub(super) async fn insert(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    request: &ConversionRequest,
    context: &ConversionContext,
    result: &ConversionResult,
) -> Result<ConversionRecord, Status> {
    let (table_definition_id, conversions) = source(&mut **tx, &request.profile_name, CONVERSIONS)
        .await?
        .ok_or_else(|| {
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-72018ff7d239")
        })?;
    let (_, metadata) = source(&mut **tx, &request.profile_name, METADATA)
        .await?
        .ok_or_else(|| {
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-073f1d742542")
        })?;
    if conversions.schema_id != schema_id || metadata.schema_id != schema_id {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-646446b89250",
        ));
    }
    let details = &result.details;
    let usage = serde_json::to_value(&context.target).map_err(json_error)?;
    let selection = serde_json::json!({
        "purpose": request.purpose,
        "options": request.options,
    });
    let metadata_id = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO {} (
            module_id, basis_date, rate_date, target_units, source_units,
            context, method, rounding, reason, usage, requested_selection, provider_evidence, schema_id
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
        RETURNING id"#,
        metadata.physical_relation(),
    )))
    .bind(result.module_id)
    .bind(request.basis_date.to_sqlx())
    .bind(details.rate_date.map(|date| date.to_sqlx()))
    .bind(details.target_units)
    .bind(details.source_units)
    .bind(&details.context)
    .bind(&details.method)
    .bind(request.rounding.as_storage_str())
    .bind(&details.reason)
    .bind(usage)
    .bind(selection)
    .bind(&details.evidence)
    .bind(schema_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(db)?;
    let id = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO {} (
            original_amount, original_currency, converted_amount, converted_currency,
            selected_by_user_id, rate_source, metadata_id, metadata_id_version, schema_id
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, 1, $8)
        RETURNING id"#,
        conversions.physical_relation(),
    )))
    .bind(*request.original.amount())
    .bind(request.original.currency().iso_alpha_code)
    .bind(*result.converted.amount())
    .bind(result.converted.currency().iso_alpha_code)
    .bind(context.actor)
    .bind(&details.source_id)
    .bind(metadata_id)
    .bind(schema_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(db)?;
    Ok(ConversionRecord {
        table_definition_id,
        record_id: id,
    })
}

/// The rate choice an earlier conversion was saved with, if it named one.
pub(super) async fn recorded_options(
    connection: &mut sqlx::PgConnection,
    profile: &str,
    evidence_id: i64,
) -> Result<Option<crate::currency_conversion::CurrencyConversionOptions>, Status> {
    let (Some((_, conversions)), Some((_, metadata))) = (
        source(&mut *connection, profile, CONVERSIONS).await?,
        source(&mut *connection, profile, METADATA).await?,
    ) else {
        return Ok(None);
    };
    let recorded = sqlx::query_scalar::<_, Option<serde_json::Value>>(sqlx::AssertSqlSafe(format!(
        r#"SELECT evidence.requested_selection -> 'options'
           FROM {} conversion
           JOIN {} evidence ON evidence.schema_id = conversion.schema_id AND evidence.id = conversion.metadata_id
           WHERE conversion.schema_id = $1 AND conversion.id = $2"#,
        conversions.physical_relation(),
        metadata.physical_relation(),
    )))
    .bind(conversions.schema_id)
    .bind(evidence_id)
    .fetch_optional(connection)
    .await
    .map_err(db)?
    .flatten();
    recorded
        .filter(|value| !value.is_null())
        .map(|value| serde_json::from_value(value).map_err(json_error))
        .transpose()
}

fn db(error: sqlx::Error) -> Status {
    crate::error::internal(format!("Conversion storage: {error}"))
}
fn json_error(error: serde_json::Error) -> Status {
    crate::error::internal(format!("Conversion metadata: {error}"))
}
