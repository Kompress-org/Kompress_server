use std::collections::{BTreeMap, BTreeSet};

use common::money::MoneyRounding;
use sqlx::{Postgres, Transaction};
use tonic::Status;

use super::{calculations::Calculation, record_fields, wire};
use crate::auth::rbac;
use crate::capabilities::ColumnVisibility;
use crate::catalog::shared::{
    cell::Cell,
    column_mapping::{TableColumnMapping, load_table_column_mappings},
    option_aliases::{self, OutputAliases},
    table_resolution::ResolvedTable,
    table_source::{self, TableSource},
};
use crate::error::{database, internal};
use crate::tables_data::ledger_position;
use crate::tables_data::operations::link_positions::{self, CapturedCell, Edge};

pub(super) struct Table {
    pub target: ResolvedTable,
    pub source: TableSource,
    pub columns: Vec<TableColumnMapping>,
    pub visibility: ColumnVisibility,
    aliases: OutputAliases,
    pub balances: BTreeSet<String>,
    pub outgoing: Vec<Edge>,
    pub scripts: Vec<Calculation>,
}

impl Table {
    pub async fn load(
        tx: &mut Transaction<'_, Postgres>,
        scope: i64,
        id: i64,
        role: Option<&str>,
        excluded: &BTreeSet<i64>,
    ) -> Result<Self, Status> {
        if excluded.contains(&id) {
            return Err(record_fields::missing());
        }
        let (schema_id, schema_name, table_name, is_global) =
            sqlx::query_as::<_, (i64, String, String, bool)>(
                "SELECT d.schema_id, s.name, d.table_name, d.is_global
                 FROM active_table_definitions d JOIN schemas s ON s.id = d.schema_id
                 WHERE d.id = $1 AND (d.schema_id = $2 OR d.is_global)",
            )
            .bind(id)
            .bind(scope)
            .fetch_optional(&mut **tx)
            .await
            .map_err(database)?
            .ok_or_else(record_fields::missing)?;
        if let Some(role) = role {
            rbac::guard::authorize_catalogue_read_on(tx, role, id).await?;
        }
        let target = ResolvedTable {
            schema_id,
            schema_name,
            table_definition_id: id,
            table_name,
            is_global,
        };
        let source = table_source::load(&mut **tx, id).await?;
        let columns = load_table_column_mappings(&mut **tx, id, &[])
            .await
            .map_err(internal)?;
        let mut visibility = crate::capabilities::for_table_on(tx, id)
            .await?
            .column_visibility(&target.table_name, &columns)?;
        // Module reference numbers are storage identities, not display labels.
        let bindings = crate::capabilities::registry()
            .value_bindings(tx, id)
            .await?;
        for binding in bindings.import_bindings() {
            if let Some(column) = columns
                .iter()
                .find(|c| c.physical_name == binding.physical_name)
            {
                visibility.hide(&column.display_name);
            }
        }
        let aliases = option_aliases::load_output_aliases(&mut **tx, id).await?;
        let balances = ledger_position::ledger_column_names(tx, id, &columns).await?;
        let outgoing = link_positions::edges(tx, id).await?;
        let scripts = Calculation::load(tx, &target, &columns, &visibility, excluded).await?;
        Ok(Self {
            target,
            source,
            columns,
            visibility,
            aliases,
            balances,
            outgoing,
            scripts,
        })
    }

    pub fn visible(&self, physical: &str) -> Option<&TableColumnMapping> {
        self.columns.iter().find(|column| {
            column.physical_name == physical
                && !common::system_column::is_internal_column(physical)
                && self.visibility.is_visible(&column.display_name)
        })
    }

    pub fn live_fields(
        &self,
        member: &mut wire::VersionMember,
        fields: &[record_fields::Field],
    ) -> Result<(), Status> {
        for field in fields {
            let column = self.visible(&field.physical).ok_or_else(|| internal("Missing version field"))?;
            let label = match &field.value {
                Cell::Text(text) => self.aliases.get(&field.name).and_then(|options| options.get(text)).cloned(),
                _ => None,
            };
            member.fields.push(wire::VersionField {
                key: field.id,
                name: field.name.clone(),
                field_type: record_fields::public_type(&field.field_type).into(),
                value: Some(field.value.to_proto()),
                label,
            });
            if field.field_type.is_money() {
                money_metadata(member, field.id, field.currency.map(|c| c.iso_alpha_code), column.rounding);
            }
        }
        Ok(())
    }

    pub fn visible_copy(&self, physical: &str, cell: &CapturedCell) -> bool {
        if let Some(column) = self.columns.iter().find(|c| c.id == cell.id) {
            return self.visible(&column.physical_name).is_some();
        }
        // A removed user projection still belongs to the accepted record.
        // Never reconstruct a module's private storage from retired metadata.
        self.source.storage.is_none() && !common::system_column::is_internal_column(physical)
    }

    pub fn copied_fields(
        &self,
        member: &mut wire::VersionMember,
        cells: &BTreeMap<String, CapturedCell>,
    ) {
        for (physical, cell) in cells {
            if !self.visible_copy(physical, cell) {
                continue;
            }
            member.fields.push(wire::VersionField {
                key: cell.id,
                name: cell.name.clone(),
                field_type: record_fields::public_type(&cell.field_type).into(),
                value: Some(cell.value.clone()),
                label: cell.label.clone(),
            });
            if let Some(rounding) = cell.rounding {
                money_metadata(member, cell.id, cell.currency(), rounding);
            }
            if let Some(manual) = &cell.manual {
                member.overrides.push(manual.clone());
            }
        }
    }
}

fn money_metadata(member: &mut wire::VersionMember, key: i64, currency: Option<&str>, rounding: MoneyRounding) {
    member.field_metadata.push(wire::VersionFieldMetadata {
        key,
        currency: currency.map(str::to_owned),
        rounding: match rounding {
            MoneyRounding::None => wire::VersionRounding::None,
            MoneyRounding::HalfUp => wire::VersionRounding::HalfUp,
        }.into(),
    });
}
