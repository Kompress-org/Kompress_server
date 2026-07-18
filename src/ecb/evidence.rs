use sqlx::{PgConnection, PgPool, Postgres, Row, Transaction};

use super::{EcbError, EurConversion, PostedValueReference};

pub async fn save_conversion_evidence(
    pool: &PgPool,
    posted_value: &PostedValueReference,
    conversion: &EurConversion,
) -> Result<i64, EcbError> {
    let mut connection = pool.acquire().await?;
    save_conversion_evidence_on_connection(&mut connection, posted_value, conversion).await
}

pub async fn save_conversion_evidence_in_transaction(
    transaction: &mut Transaction<'_, Postgres>,
    posted_value: &PostedValueReference,
    conversion: &EurConversion,
) -> Result<i64, EcbError> {
    save_conversion_evidence_on_connection(&mut **transaction, posted_value, conversion).await
}

async fn save_conversion_evidence_on_connection(
    connection: &mut PgConnection,
    posted_value: &PostedValueReference,
    conversion: &EurConversion,
) -> Result<i64, EcbError> {
    if posted_value.row_revision <= 0 {
        return Err(EcbError::InvalidEvidence(
            "row revision must be greater than zero".to_string(),
        ));
    }
    let column_is_money = sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS (
               SELECT 1
               FROM table_definition_columns column_definition
               JOIN table_definitions definition
                 ON definition.id = column_definition.table_definition_id
               WHERE definition.id = $1
                 AND definition.deleted = FALSE
                 AND column_definition.physical_name = $2
                 AND LOWER(column_definition.field_type) = 'money'
           )"#,
    )
    .bind(posted_value.table_definition_id)
    .bind(&posted_value.column_physical_name)
    .fetch_one(&mut *connection)
    .await?;
    if !column_is_money {
        return Err(EcbError::InvalidEvidence(
            "evidence target must be an existing money column".to_string(),
        ));
    }

    let (rate_date, units_per_eur, rate_observation_id) = conversion
        .rate_observation
        .as_ref()
        .map(|observation| {
            (
                Some(observation.rate_date),
                Some(observation.units_per_eur),
                Some(observation.id),
            )
        })
        .unwrap_or((None, None, None));
    let row = sqlx::query(
        r#"INSERT INTO ecb_conversion_evidence (
               table_definition_id, record_id, row_revision, column_physical_name,
               original_amount, original_currency, eur_amount,
               conversion_context, anchor_date, determination_method,
               rounding_method, rate_date, units_per_eur, rate_observation_id
           )
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
           RETURNING id"#,
    )
    .bind(posted_value.table_definition_id)
    .bind(posted_value.record_id)
    .bind(posted_value.row_revision)
    .bind(&posted_value.column_physical_name)
    .bind(conversion.original_amount)
    .bind(conversion.original_currency.code())
    .bind(conversion.eur_amount)
    .bind(conversion.context.database_name())
    .bind(conversion.context.anchor_date())
    .bind(conversion.determination_method)
    .bind(conversion.rounding_method)
    .bind(rate_date)
    .bind(units_per_eur)
    .bind(rate_observation_id)
    .fetch_one(&mut *connection)
    .await?;
    row.try_get("id").map_err(EcbError::from)
}
