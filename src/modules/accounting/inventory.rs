use sqlx::{Postgres, Transaction};
use tonic::Status;

pub(crate) async fn valuation_currency(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
) -> Result<String, Status> {
    let relations =
        super::relations::resolve_accounting_relations_for_schema_id(tx, schema_id).await?;
    super::relations::accounting_currency(tx, &relations).await
}
