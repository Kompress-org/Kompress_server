//! Movement IDs are read from a saved row or one of its exact reference
//! paths. Clients never supply a stream name or movement ID.
use super::operations::link_positions::{LinkPosition, referenced_position};
use crate::auth::rbac::{self, action};
use crate::catalog::shared::{
    column_mapping::{TableColumnMapping, load_table_column_mappings},
    row_data::ColumnNames,
    table_resolution::{require_data_scope, resolve_visible_table},
};
use crate::db::DatabaseContext;
use crate::error::internal;
use crate::ledgers::numeric::{ColumnLedgerEntry, get_column_ledger_entry};
use crate::catalog::shared::cell::Cell;
use common::proto::kompress::tables_data::{LedgerMovement, LedgerPosition, LedgerPositionRequest, PinnedField, record_timestamp};
use tonic::{Code, Status};
use common::proto::kompress::table_definition::ColumnDefinition;
use std::collections::BTreeSet;

pub(crate) async fn ledger_column_names(
    conn: &mut sqlx::PgConnection,
    table_id: i64,
    columns: &[TableColumnMapping],
) -> Result<BTreeSet<String>, Status> {
    if !columns.iter().any(|column| column.field_type.is_numeric()) {
        return Ok(BTreeSet::new());
    }
    let stored = crate::catalog::repo::tables::columns_by_id(conn, table_id)
        .await
        .and_then(crate::catalog::repo::required)
        .map_err(internal)?;
    let declarations: Vec<ColumnDefinition> =
        serde_json::from_value(stored).map_err(crate::error::internal)?;
    if !declarations.iter().any(|column| column.quantity_ledger) {
        return Ok(BTreeSet::new());
    }
    let names = ColumnNames::from_mappings(columns)?;
    declarations
        .iter()
        .filter(|column| column.quantity_ledger)
        .map(|column| names.physical(&column.name).map(str::to_owned))
        .collect()
}

fn invalid() -> Status {
    crate::i18n::status(Code::InvalidArgument, "server-b89bcb2411b4")
}

fn movement(column: String, entry: ColumnLedgerEntry) -> LedgerMovement {
    match entry {
        ColumnLedgerEntry::Quantity(e) => LedgerMovement {
            column, entry_id: Some(e.id), corrects: e.corrects_entry_id, created_at: Some(record_timestamp(e.created_at)),
            balance: Some(Cell::Decimal(e.balance).to_proto()), unit: e.unit,
            added: e.add.map(|v| Cell::Decimal(v).to_proto()),
            subtracted: e.subtract.map(|v| Cell::Decimal(v).to_proto()),
        },
        ColumnLedgerEntry::Money(e) => LedgerMovement {
            column, entry_id: Some(e.id), corrects: e.corrects_entry_id, created_at: Some(record_timestamp(e.created_at)),
            balance: Some(Cell::Money(e.balance).to_proto()), unit: String::new(),
            added: e.add.map(|v| Cell::Money(v).to_proto()),
            subtracted: e.subtract.map(|v| Cell::Money(v).to_proto()),
        },
    }
}

pub(super) async fn get_ledger_position(
    db: &DatabaseContext, role: &str, args: LedgerPositionRequest,
) -> Result<LedgerPosition, Status> {
    let origin = args.origin.ok_or_else(invalid)?;
    if origin.id < 1 || origin.version < 0 || args.path.len() + args.source_path_ids.len() > 32
        || (!args.source_path_ids.is_empty() && (origin.version == 0 || args.source_path_ids.iter().any(|id| *id < 1)))
    {
        return Err(invalid());
    }
    let access = rbac::guard::authorize_table_read_for_role(
        db, role, &origin.profile_name, &origin.table_name,
    ).await?;
    let mut tx = db.begin().await.map_err(internal)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *tx).await.map_err(internal)?;
    require_data_scope(&mut *tx, &origin.profile_name).await?;
    let source = resolve_visible_table(&mut *tx, &origin.profile_name, &origin.table_name).await?;
    let mut table = source.table_definition_id;
    if table != access.table_definition_id { return Err(invalid()) }
    if origin.version != 0 {
        match super::verify_row_version_digest(&mut tx, table, origin.id, origin.version).await {
            Err(status) if status.code() == Code::NotFound => return Ok(LedgerPosition::default()),
            result => { result?; }
        }
    }
    let mut schema = source.schema_id;
    let mut name = source.table_name;
    let mut position: Option<LinkPosition> = None;
    let mut copied_column = None;
    if let Some(copied) = args.copied {
        if origin.version != 0 || !args.path.is_empty() || copied.expected_revision <= 0 {
            return Err(invalid());
        }
        let saved = super::operations::copied_fields::source_position(
            &mut tx, role, &origin, &copied,
        ).await?;
        schema = saved.target.schema_id;
        table = saved.target.table_definition_id;
        name = saved.target.table_name;
        copied_column = Some(saved.column);
        position = Some(saved.position);
    }
    enum Step {
        Saved(i64),
        Alias(String),
    }
    let path = args.source_path_ids.into_iter().map(Step::Saved)
        .chain(args.path.into_iter().map(Step::Alias));
    for step in path {
        let columns = load_table_column_mappings(&mut *tx, table, &[]).await.map_err(internal)?;
        let visibility = crate::capabilities::for_table_on(&mut tx, table).await?
            .column_visibility(&name, &columns)?;
        let names = ColumnNames::from_mappings(&columns)?;
        // A renamed link keeps its identity. Never follow a new link that
        // happens to reuse the original alias. Both paths use the same guards.
        let physical = match step {
            Step::Alias(alias) => names.physical(&alias)?,
            Step::Saved(id) => {
                let Some(column) = columns.iter().find(|c| c.id == id) else {
                    return Ok(LedgerPosition::default());
                };
                column.physical_name.as_str()
            }
        };
        if !visibility.is_visible(names.alias(physical)?) {
            return Ok(LedgerPosition::default());
        }
        let link: Option<(String, i64, String)> = sqlx::query_as(
            "SELECT l.version_column_name, t.id, t.table_name FROM table_definition_links l
             JOIN table_definitions t ON t.id = l.linked_table_id AND NOT t.deleted
             JOIN table_definition_columns c ON c.id = l.column_id AND c.table_definition_id = l.source_table_id
             WHERE l.source_table_id = $1 AND c.physical_name = $2 AND c.child_link_column_id IS NULL",
        ).bind(table).bind(physical)
            .fetch_optional(&mut *tx).await.map_err(internal)?;
        let Some((key, target, target_name)) = link else { return Ok(LedgerPosition::default()) };
        let next = match position.take() {
            Some(mut saved) => saved.links.remove(&key),
            None if origin.version != 0 => {
                let saved: Option<serde_json::Value> = sqlx::query_scalar(
                    "SELECT snapshot -> '$link_positions' -> $4::text FROM table_row_versions
                     WHERE table_definition_id = $1 AND source_row_id = $2 AND version_number = $3",
                ).bind(table).bind(origin.id).bind(origin.version).bind(&key)
                    .fetch_one(&mut *tx).await.map_err(internal)?;
                saved.map(serde_json::from_value).transpose().map_err(internal)?
            }
            None => referenced_position(&mut tx, table, origin.id, &key).await?,
        };
        let Some(saved) = next.filter(|p| p.table == target) else { return Ok(LedgerPosition::default()) };
        let visible = resolve_visible_table(&mut *tx, &origin.profile_name, &target_name).await?;
        if visible.table_definition_id != target { return Err(invalid()) }
        rbac::authorize_catalogue_on(&mut tx, role, target, action::READ).await?;
        schema = visible.schema_id;
        table = target;
        name = target_name;
        position = Some(saved);
    }
    let (id, version, mut pointers, mut values) = match position {
        Some(saved) => {
            let at = if copied_column.is_some() { saved.revision } else { saved.version };
            (saved.id, at, saved.ledger_entry_ids, saved.cells)
        }
        None if origin.version == 0 => return Ok(LedgerPosition::default()),
        None => {
            let ids = match super::row_version_ledger_entry_ids(
                &mut tx, schema, table, origin.id, origin.version,
            ).await {
                Ok(ids) => ids,
                Err(error) if error.code() == Code::NotFound => return Ok(LedgerPosition::default()),
                Err(error) => return Err(error),
            };
            (origin.id, origin.version, ids, Default::default())
        }
    };
    let columns = load_table_column_mappings(&mut *tx, table, &[]).await.map_err(internal)?;
    let visibility = crate::capabilities::for_table_on(&mut tx, table).await?
        .column_visibility(&name, &columns)?;
    if let Some(column) = copied_column
        && !columns.iter().any(|c| c.physical_name == column && visibility.is_visible(&c.display_name))
    {
        return Err(crate::i18n::status(Code::PermissionDenied, "server-copied-fields-unsupported"));
    }
    let mut result = LedgerPosition {
        table_name: name, row_id: id, row_version: version, ..Default::default()
    };
    for column in columns {
        let physical = &column.physical_name;
        if common::system_column::is_internal_column(physical) || !visibility.is_visible(&column.display_name) {
            continue;
        }
        if let Some(value) = values.remove(physical) {
            if value.id != column.id { continue }
            result.pinned_values.insert(value.id, PinnedField {
                name: column.display_name.clone(),
                field_type: super::operations::row_history::public_type(&value.field_type).into(),
                value: Some(value.value),
            });
        }
        let Some(pointer) = pointers.remove(physical) else { continue };
        result.movements.push(if let Some(entry_id) = pointer {
            let entry = get_column_ledger_entry(
                &mut tx, schema, table, id, physical, entry_id,
            ).await?;
            movement(column.display_name, entry)
        } else {
            LedgerMovement { column: column.display_name, ..Default::default() }
        });
    }
    tx.commit().await.map_err(internal)?;
    Ok(result)
}
