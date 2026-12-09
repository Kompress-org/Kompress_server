use serde::{Deserialize, Serialize};
use sqlx::{Postgres, Transaction};
use tonic::Status;

use super::Module;
use crate::modules::accounting;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(
    tag = "module",
    content = "value",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub(crate) enum InventoryDocumentPosting {
    Accounting(accounting::inventory::DocumentPosting),
}

impl Module {
    pub(crate) async fn inventory_source_posting(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
        table_id: i64,
        record_id: i64,
    ) -> Result<Option<InventoryDocumentPosting>, Status> {
        match self {
            Self::Accounting(_) => Ok(accounting::inventory::source_posting(
                tx, schema_id, table_id, record_id,
            )
            .await?
            .map(InventoryDocumentPosting::Accounting)),
            _ => Err(Status::failed_precondition(
                "The selected accounting engine does not support inventory accounting",
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn posting_snapshots_require_an_explicit_module() {
        let evidence = serde_json::json!({
            "source": { "table_id": 12, "row_id": 34 }, "line_id": 56, "account": 78,
            "date": "2026-09-30", "amount": { "amount": "12.50", "currency": "EUR" },
        });
        assert!(serde_json::from_value::<InventoryDocumentPosting>(evidence.clone()).is_err());
        let tagged = serde_json::json!({ "module": "accounting", "value": evidence });
        let posting: InventoryDocumentPosting = serde_json::from_value(tagged.clone()).unwrap();
        assert_eq!(serde_json::to_value(posting).unwrap(), tagged);
        let mut unknown = tagged;
        unknown["module"] = serde_json::json!("unknown");
        assert!(serde_json::from_value::<InventoryDocumentPosting>(unknown).is_err());
    }
}
