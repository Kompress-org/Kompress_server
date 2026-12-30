use std::collections::{BTreeMap, BTreeSet};

use common::money::MoneyRounding;
use sqlx::{Postgres, Transaction};
use tonic::Status;

use super::{
    EXCLUDED_TABLE_IDS, calculations::Calculation, relations::Incoming, row_history, wire,
};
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
use crate::tables_data::operations::{
    link_positions::{self, CapturedCell, Edge},
    row_versioning,
};

pub(super) struct Table {
    pub target: ResolvedTable,
    pub source: TableSource,
    pub columns: Vec<TableColumnMapping>,
    pub visibility: ColumnVisibility,
    aliases: OutputAliases,
    pub balances: BTreeSet<String>,
    pub outgoing: Vec<Edge>,
    pub incoming: Vec<Incoming>,
    pub scripts: Vec<Calculation>,
}

impl Table {
    pub async fn load(
        tx: &mut Transaction<'_, Postgres>,
        scope: i64,
        id: i64,
        role: Option<&str>,
    ) -> Result<Self, Status> {
        if EXCLUDED_TABLE_IDS.contains(&id) {
            return Err(row_history::missing());
        }
        let (schema_id, schema_name, table_name, is_global) =
            sqlx::query_as::<_, (i64, String, String, bool)>(
                "SELECT d.schema_id, s.name, d.table_name, d.is_global
                 FROM table_definitions d JOIN schemas s ON s.id = d.schema_id
                 WHERE d.id = $1 AND NOT d.deleted AND (d.schema_id = $2 OR d.is_global)",
            )
            .bind(id)
            .bind(scope)
            .fetch_optional(&mut **tx)
            .await
            .map_err(database)?
            .ok_or_else(row_history::missing)?;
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
        // Module reference numbers are storage identities. As in row history,
        // never expose them as historical display labels.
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
        let balances = row_versioning::ledger_column_names(tx, id, &columns).await?;
        let outgoing = link_positions::edges(tx, id).await?;
        let incoming = Incoming::load(tx, scope, id).await?;
        let scripts = Calculation::load(tx, &target, &columns, &visibility).await?;
        Ok(Self {
            target,
            source,
            columns,
            visibility,
            aliases,
            balances,
            outgoing,
            incoming,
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

    fn append(
        &self,
        member: &mut wire::VersionMember,
        column: &TableColumnMapping,
        value: &Cell,
        currency: Option<&str>,
    ) {
        let name = &column.display_name;
        let alias = match value {
            Cell::Text(text) => self.aliases.get(name).and_then(|options| options.get(text)),
            _ => None,
        };
        member.fields.push(wire::RowHistoryField {
            key: column.id,
            name: name.clone(),
            field_type: row_history::public_type(&column.field_type).into(),
            value: Some(match alias {
                Some(text) => Cell::Text(text.clone()).to_proto(),
                None => value.to_proto(),
            }),
            ..Default::default()
        });
        if column.field_type.is_money() {
            member.field_metadata.push(wire::VersionFieldMetadata {
                key: column.id,
                currency: currency.or(column.currency.as_deref()).map(str::to_owned),
                rounding: match column.rounding {
                    MoneyRounding::None => wire::VersionRounding::None,
                    MoneyRounding::HalfUp => wire::VersionRounding::HalfUp,
                }
                .into(),
            });
        }
    }

    pub fn live_fields(
        &self,
        member: &mut wire::VersionMember,
        fields: &[row_history::Field],
    ) -> Result<(), Status> {
        for field in fields {
            let column = self
                .visible(&field.physical)
                .ok_or_else(|| internal("Missing version field"))?;
            self.append(
                member,
                column,
                &field.value,
                field.currency.map(|c| c.iso_alpha_code),
            );
        }
        Ok(())
    }

    pub fn copied_fields(
        &self,
        member: &mut wire::VersionMember,
        cells: &BTreeMap<String, CapturedCell>,
    ) -> Result<(), Status> {
        for column in &self.columns {
            let physical = &column.physical_name;
            let Some(cell) = cells.get(physical) else {
                continue;
            };
            if self.visible(physical).is_some() {
                self.append(member, column, &cell.read(column)?, cell.currency());
            }
        }
        Ok(())
    }
}
