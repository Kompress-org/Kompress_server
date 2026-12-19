//! Restore and duplicate review server-read proofs, including changes to the
//! quote that do not change the rounded amount. Never expose a temporary id.
use common::field_type::RateMode;
use common::proto::kompress::tables_data::ConversionChange;
use serde_json::Value;
use sqlx::{PgConnection, Postgres, Transaction};
use std::collections::HashMap;
use tonic::Status;

use super::ledger_review::Effects;
use crate::auth::rbac;
use crate::catalog::shared::{
    column_mapping::TableColumnMapping, row_data::ColumnNames, table_source::TableSource,
};
use crate::column_types::{
    conversion::{self, ConversionColumn, SavedConversion},
    money::money_from_decimal,
    row_currency::CurrencySources,
};
use crate::error::internal;
use crate::modules::exchange_rates::application::stored_rate;
use crate::tables_data::row_locks::owner_link;

pub(super) struct Rates {
    pub(super) columns: Vec<ConversionColumn>,
    sources: CurrencySources,
    names: ColumnNames,
    table: i64,
}

impl Rates {
    pub(super) async fn load(
        conn: &mut PgConnection,
        table: i64,
        mappings: &[TableColumnMapping],
    ) -> Result<Self, Status> {
        let columns = conversion::load(&mut *conn, table, mappings).await?;
        Ok(Self {
            columns,
            sources: CurrencySources::load(conn, table, mappings).await?,
            names: ColumnNames::from_mappings(mappings)?,
            table,
        })
    }

    pub(super) async fn read(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        source: &TableSource,
        id: i64,
    ) -> Result<Vec<SavedConversion>, Status> {
        conversion::read_saved(tx, &self.columns, &self.sources, source, id).await
    }

    pub(super) fn proof(&self, name: &str) -> bool {
        self.columns.iter().any(|column| column.link == name)
    }

    pub(super) fn restore_input(&self, name: &str, snapshot: &Value) -> Result<bool, Status> {
        for column in &self.columns {
            if column.inherit_owner_rate || snapshot.get(&column.link).is_none() {
                continue;
            }
            if column.rate == name || column.rate_mode == name {
                return Ok(true);
            }
            if column.rate_date == name {
                let mode = snapshot[&column.rate_mode]
                    .as_str()
                    .ok_or_else(super::row_restore::incomplete)?;
                return Ok(matches!(
                    RateMode::parse(mode).map_err(internal)?,
                    RateMode::Date | RateMode::DateAndRate
                ));
            }
        }
        Ok(false)
    }

    /// The same observation may have been used by multiple row revisions.
    /// A different receipt alone is not a reason to create another revision.
    pub(super) async fn quote_changed(
        &self,
        conn: &mut PgConnection,
        profile: &str,
        snapshot: &Value,
        compatible: &HashMap<&str, &super::row_history::Field>,
        before: &[SavedConversion],
    ) -> Result<bool, Status> {
        for (column, row) in self.columns.iter().zip(before) {
            let Some(saved) = snapshot.get(&column.link) else {
                continue;
            };
            let old = if saved.is_null() {
                None
            } else {
                Some(saved.as_i64().ok_or_else(super::row_restore::incomplete)?)
            };
            if old == row.link {
                continue;
            }
            let (Some(proof), Some(current)) = (old, row.link) else {
                return Ok(true);
            };
            let currency = compatible
                .get(column.amount.as_str())
                .and_then(|field| field.currency)
                .ok_or_else(super::row_restore::incomplete)?
                .iso_alpha_code;
            if row.currency.as_deref() != Some(currency) {
                return Ok(true);
            }
            let target = column.target.iso_alpha_code;
            if stored_rate(conn, profile, proof, currency, target).await?
                != stored_rate(conn, profile, current, currency, target).await?
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub(super) async fn review(
        &self,
        conn: &mut PgConnection,
        role: &str,
        profile: &str,
        table_name: &str,
        visibility: &crate::capabilities::ColumnVisibility,
        id: i64,
        mutation: crate::capabilities::RowMutation,
        before: &[SavedConversion],
        after: &[SavedConversion],
        proof: &mut Vec<u8>,
    ) -> Result<Vec<ConversionChange>, Status> {
        if self.columns.is_empty() {
            return Ok(Vec::new());
        }
        let mut effects = Effects::new(role, profile);
        for (index, (column, saved)) in self.columns.iter().zip(after).enumerate() {
            let original = before.get(index);
            if mutation == crate::capabilities::RowMutation::Update && original == Some(saved) {
                continue;
            }
            let old = original.and_then(|row| row.link);
            let waiting = |row: &SavedConversion| {
                row.link.is_none()
                    && row.amount.is_some()
                    && row.currency.as_deref() != Some(column.target.iso_alpha_code)
            };
            if old.is_none()
                && saved.link.is_none()
                && !waiting(saved)
                && !original.is_some_and(waiting)
            {
                continue;
            }
            effects.authorize_rates()?;
            for name in [
                &column.amount, &column.converted, &column.link, &column.date,
                &column.rate_mode, &column.rate, &column.rate_date,
            ] {
                if !visibility.is_visible(self.names.alias(name)?) {
                    return Err(crate::i18n::status(tonic::Code::PermissionDenied, "server-289a253ce037"));
                }
            }
            if column.inherit_owner_rate {
                let (owner, _) = owner_link(conn, self.table)
                    .await?
                    .ok_or_else(super::row_restore::incomplete)?;
                rbac::authorize_catalogue_read_on(conn, role, owner).await?;
            }
            // Waiting rows have no evidence yet. Bind the input money, date
            // and selector too, including the exact saved custom generation.
            let amount = saved
                .amount
                .zip(saved.currency.as_deref())
                .map(|(amount, currency)| {
                    money_from_decimal(amount, currency)
                        .map(|value| common::iso_money::money_to_proto(&value))
                })
                .transpose()
                .map_err(internal)?;
            serde_json::to_writer(
                &mut *proof,
                &(
                    self.table,
                    id,
                    &column.amount,
                    amount,
                    saved.date,
                    saved.rate_mode.as_str(),
                    saved.rate_date,
                    saved.rate,
                    saved.rate_version,
                ),
            )
            .map_err(internal)?;
            let before = effects.evidence(conn, old, false).await?;
            let after = effects
                .evidence(conn, saved.link, old != saved.link)
                .await?;
            effects.conversions.push(ConversionChange {
                table_name: table_name.to_owned(),
                id,
                amount_column: self.names.alias(&column.amount)?.to_owned(),
                rate_group: column.rate_group.clone(),
                before,
                after,
                waiting: waiting(saved),
            });
        }
        proof.extend_from_slice(&effects.conversion_proof);
        Ok(effects.conversions)
    }
}
