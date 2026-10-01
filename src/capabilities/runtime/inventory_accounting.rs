use serde::{Deserialize, Serialize};
use sqlx::{Postgres, Transaction};
use tonic::Status;

use super::Module;
use crate::column_types::money::IsoMoney;
use crate::modules::accounting;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(untagged)]
pub(crate) enum InventoryAccountingRule {
    Accounting(accounting::inventory_rules::Rule),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(untagged)]
pub(crate) enum InventoryDocumentPosting {
    Accounting(accounting::inventory::DocumentPosting),
}

impl InventoryDocumentPosting {
    pub(crate) fn amount(&self) -> IsoMoney {
        match self {
            Self::Accounting(posting) => posting.amount,
        }
    }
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
    fn moving_posting_evidence_to_its_provider_preserves_stored_snapshots() {
        let evidence = serde_json::json!({
            "source": { "table_id": 12, "row_id": 34 }, "line_id": 56, "account": 78,
            "date": "2026-09-30", "amount": { "amount": "12.5", "currency": "EUR" },
        });
        let posting: InventoryDocumentPosting = serde_json::from_value(evidence.clone()).unwrap();
        assert_eq!(posting.amount().amount().normalize().to_string(), "12.5");
        assert_eq!(serde_json::to_value(posting).unwrap(), evidence);
    }

    #[test]
    fn moving_rule_evidence_to_its_provider_preserves_stored_snapshots() {
        let evidence = serde_json::json!({
            "id": 1, "effect": "receipt", "binding_id": 2,
            "asset": 3, "offset": 4, "trigger": "immediate",
        });
        let rule: InventoryAccountingRule = serde_json::from_value(evidence.clone()).unwrap();
        assert_eq!(serde_json::to_value(rule).unwrap(), evidence);
    }
}
