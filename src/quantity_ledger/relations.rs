use sqlx::{PgPool, Postgres, Transaction};
use tonic::Status;

pub const QUANTITY_LEDGER_TABLE_NAME: &str = "quantity_ledger";

#[derive(Clone, Debug)]
pub(crate) struct QuantityLedgerRelation {
    profile_name: String,
    table: String,
}

impl QuantityLedgerRelation {
    fn new(profile_name: String) -> Self {
        let table = format!(
            "{}.{}",
            quote_identifier(&profile_name),
            quote_identifier(QUANTITY_LEDGER_TABLE_NAME)
        );
        Self {
            profile_name,
            table,
        }
    }

    pub(crate) fn profile_name(&self) -> &str {
        &self.profile_name
    }

    pub(crate) fn table(&self) -> &str {
        &self.table
    }
}

pub(crate) async fn resolve_quantity_ledger_relation(
    pool: &PgPool,
    profile_name: &str,
) -> Result<QuantityLedgerRelation, Status> {
    let profile_name = sqlx::query_scalar::<_, String>(
        r#"SELECT profile.name
           FROM schemas profile
           JOIN table_definitions definition ON definition.schema_id = profile.id
           WHERE profile.name = $1
             AND definition.table_name = $2
             AND definition.table_kind = 'system'"#,
    )
    .bind(profile_name)
    .bind(QUANTITY_LEDGER_TABLE_NAME)
    .fetch_optional(pool)
    .await
    .map_err(|error| crate::shared::error::internal(format!("Quantity ledger lookup failed: {error}")))?
    .ok_or_else(|| {
        Status::failed_precondition(format!(
            "Quantity ledger is not enabled for profile '{profile_name}'"
        ))
    })?;
    Ok(QuantityLedgerRelation::new(profile_name))
}

pub(crate) async fn resolve_quantity_ledger_relation_in_transaction(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
) -> Result<QuantityLedgerRelation, Status> {
    let profile_name = sqlx::query_scalar::<_, String>(
        r#"SELECT profile.name
           FROM schemas profile
           JOIN table_definitions definition ON definition.schema_id = profile.id
           WHERE profile.name = $1
             AND definition.table_name = $2
             AND definition.table_kind = 'system'"#,
    )
    .bind(profile_name)
    .bind(QUANTITY_LEDGER_TABLE_NAME)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| crate::shared::error::internal(format!("Quantity ledger lookup failed: {error}")))?
    .ok_or_else(|| {
        Status::failed_precondition(format!(
            "Quantity ledger is not enabled for profile '{profile_name}'"
        ))
    })?;
    Ok(QuantityLedgerRelation::new(profile_name))
}

fn quote_identifier(identifier: &str) -> String {
    format!(r#""{}""#, identifier.replace('"', "\"\""))
}
