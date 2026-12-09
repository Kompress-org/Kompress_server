use jiff::civil::Date;
use serde::{Deserialize, Serialize};
use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::capabilities::runtime::InventoryDocumentPosting as DocumentPosting;

use super::configuration::Settings;

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct BusinessDate(#[serde(with = "super::snapshot_codec::date")] pub Date);

pub(crate) async fn capture_document_posting(
    tx: &mut Transaction<'_, Postgres>,
    profile: &str,
    schema: i64,
    table: i64,
    row: i64,
) -> Result<Option<DocumentPosting>, Status> {
    let enabled: bool = crate::catalog::repo::profile_modules::profile_selects_any(
        &mut **tx,
        profile,
        &["inventory_valuation"],
    )
    .await
    .map_err(crate::error::internal)?;
    if !enabled {
        return Ok(None);
    }
    let bound: bool = sqlx::query_scalar!("SELECT EXISTS (SELECT 1 FROM stock_inputs WHERE schema_id = $1 AND deleted = FALSE AND (source_table_id = $2 OR header_table_id = $2)) AS \"exists!\"", schema, table).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    if !bound || !Settings::load(&mut **tx, schema).await?.accounting_enabled {
        return Ok(None);
    }
    let selected = crate::capabilities::for_schema_on(&mut **tx, schema).await?;
    match selected.inventory_accounting_provider()? {
        Some(provider) => {
            provider
                .inventory_source_posting(tx, schema, table, row)
                .await
        }
        None => Ok(None),
    }
}
