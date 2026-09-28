use jiff::civil::Date;
use serde::{Deserialize, Serialize};
use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::column_types::money::{IsoMoney, subtract_money};
use crate::modules::accounting::inventory as books;

use super::accounting_effects::EffectChange;
use super::accounting_rules::Rule;
use super::configuration::Settings;

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub(super) struct BusinessDate(#[serde(with = "super::snapshot_codec::date")] pub Date);

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct OpenAdjustment {
    pub date: BusinessDate,
    pub reason: String,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum OpeningRecognition {
    PostOpening,
    ReconcileExisting,
}

#[derive(Clone, Debug, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub(super) struct AccountingOptions {
    pub adjustment: Option<OpenAdjustment>,
    pub opening: Option<OpeningRecognition>,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum ObligationState {
    Posted,
    Pending,
    NoMonetaryEffect,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Recognition {
    pub effective: BusinessDate,
    pub posting: BusinessDate,
    pub period_id: i64,
    pub reason: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PreparedObligation {
    pub id: i64,
    pub previous: Option<i64>,
    pub change: EffectChange,
    pub rule: Rule,
    pub business_date: BusinessDate,
    pub recognition: Option<Recognition>,
    pub state: ObligationState,
    pub document_sources: Vec<super::model::RecordIdentity>,
    pub document_postings: Vec<DocumentPosting>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DocumentPosting {
    pub source: super::model::RecordIdentity,
    pub line_id: i64,
    pub account: i64,
    pub date: BusinessDate,
    #[serde(with = "super::snapshot_codec::money")]
    pub amount: IsoMoney,
}

pub(crate) async fn capture_document_posting(
    tx: &mut Transaction<'_, Postgres>, profile: &str, schema: i64, table: i64, row: i64,
) -> Result<Option<DocumentPosting>, Status> {
    let enabled: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM profile_modules WHERE scope_name = $1 AND module_id = 'inventory_valuation')")
        .bind(profile).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    if !enabled { return Ok(None); }
    let bound: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM inventory_bindings WHERE schema_id = $1 AND deleted = FALSE AND (source_table_id = $2 OR header_table_id = $2))")
        .bind(schema).bind(table).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    if !bound || !Settings::load(&mut **tx, schema).await?.accounting_enabled { return Ok(None); }
    Ok(books::source_posting(tx, schema, table, row).await?.map(|(line_id, account, date, amount)| DocumentPosting {
        source: super::model::RecordIdentity { table_id: table, row_id: row }, line_id, account, date: BusinessDate(date), amount,
    }))
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct DocumentAccountingChange {
    pub before: Option<DocumentPosting>,
    pub after: Option<DocumentPosting>,
}

impl PreparedObligation {
    pub(super) fn posting_delta(&self) -> Result<IsoMoney, Status> {
        self.document_postings.iter().try_fold(self.change.carrying_delta, |amount, posting|
            subtract_money(amount, posting.amount).map_err(Status::out_of_range))
    }
}
