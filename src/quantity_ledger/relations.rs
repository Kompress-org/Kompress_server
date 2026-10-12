use sqlx::{PgPool, Postgres, Transaction};
use tonic::Status;

pub const QUANTITY_LEDGER_TABLE_NAME: &str = "quantity_ledger";

#[derive(Clone, Debug)]
pub(crate) struct QuantityLedgerRelation {
    profile_name: String,
    table: String,
    storage: String,
    schema_id: i64,
}

impl QuantityLedgerRelation {
    fn new(schema_id: i64, profile_name: String, control_schema: String) -> Self {
        let storage = format!(
            "{}.{}",
            quote_identifier(&control_schema),
            quote_identifier(QUANTITY_LEDGER_TABLE_NAME)
        );
        Self {
            profile_name,
            table: format!("(SELECT * FROM {storage} WHERE schema_id = {schema_id})"),
            storage,
            schema_id,
        }
    }

    pub(crate) fn storage(&self) -> &str {
        &self.storage
    }

    pub(crate) fn schema_id(&self) -> i64 {
        self.schema_id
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
    let (schema_id, stored_name, control_schema) = sqlx::query_as::<_, (i64, String, String)>(
        r#"SELECT profile.id, profile.name, namespace.nspname
           FROM schemas profile
           JOIN pg_class relation ON relation.oid = profile.tableoid
           JOIN pg_namespace namespace ON namespace.oid = relation.relnamespace
           WHERE profile.name = $1"#,
    )
    .bind(profile_name)
    .fetch_optional(pool)
    .await
    .map_err(|error| crate::error::internal(format!("Quantity ledger lookup failed: {error}")))?
    .ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-067ddc97a240",
            &[("v0", format!("{}", profile_name))],
        )
    })?;
    Ok(QuantityLedgerRelation::new(
        schema_id,
        stored_name,
        control_schema,
    ))
}

pub(crate) async fn resolve_quantity_ledger_relation_in_transaction(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
) -> Result<QuantityLedgerRelation, Status> {
    let (schema_id, stored_name, control_schema) = sqlx::query_as::<_, (i64, String, String)>(
        r#"SELECT profile.id, profile.name, namespace.nspname
           FROM schemas profile
           JOIN pg_class relation ON relation.oid = profile.tableoid
           JOIN pg_namespace namespace ON namespace.oid = relation.relnamespace
           WHERE profile.name = $1"#,
    )
    .bind(profile_name)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Quantity ledger lookup failed: {error}")))?
    .ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-067ddc97a240",
            &[("v0", format!("{}", profile_name))],
        )
    })?;
    Ok(QuantityLedgerRelation::new(
        schema_id,
        stored_name,
        control_schema,
    ))
}

fn quote_identifier(identifier: &str) -> String {
    format!(r#""{}""#, identifier.replace('"', "\"\""))
}
