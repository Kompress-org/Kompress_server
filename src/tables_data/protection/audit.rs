use super::*;
use crate::{
    catalog::shared::{
        column_mapping::load_table_column_mappings, table_resolution::ResolvedTable,
    },
    tables_data::{
        audit_events::{
            RowAuditEventKind, RowAuditEventRecord, RowAuditEventSpec, record_row_audit_event,
        },
        operations::record_fields,
    },
};
use common::proto::kompress::{common::CellValue, tables_data::DuplicateValueChange};
use serde_json::{Value, json};
use std::collections::BTreeMap;

type Values = BTreeMap<String, (i32, CellValue)>;

pub(super) async fn values(
    tx: &mut Transaction<'_, Postgres>,
    table: &ResolvedTable,
    source: &TableSource,
    row: i64,
) -> Result<Values, Status> {
    let id = table.table_definition_id;
    let columns = load_table_column_mappings(&mut **tx, id, &[])
        .await
        .map_err(internal)?;
    let visible = crate::capabilities::for_table_on(tx, id)
        .await?
        .column_visibility(&table.table_name, &columns)?;
    let saved = record_fields::live_fields(tx, table, source, row, &columns, &visible)
        .await?
        .ok_or_else(stale)?;
    let hidden:Vec<i64>=sqlx::query_scalar("SELECT id FROM table_definition_columns WHERE table_definition_id = $1 AND hidden_from_forms")
        .bind(id).fetch_all(&mut **tx).await.map_err(internal)?;
    Ok(saved
        .fields
        .into_iter()
        .filter(|f| !hidden.contains(&f.id))
        .map(|f| {
            (
                f.name,
                (
                    record_fields::public_type(&f.field_type).into(),
                    f.value.to_proto(),
                ),
            )
        })
        .collect())
}

pub(super) fn changes(before: &Values, after: &Values) -> Vec<DuplicateValueChange> {
    before
        .keys()
        .chain(after.keys())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .filter_map(|column| {
            let old = before.get(column);
            let new = after.get(column);
            if old == new {
                return None;
            }
            Some(DuplicateValueChange {
                column: column.clone(),
                field_type: old.or(new)?.0,
                before: old.map(|v| v.1.clone()),
                after: new.map(|v| v.1.clone()),
                ..Default::default()
            })
        })
        .collect()
}

pub(in crate::tables_data) struct Save {
    actor: Uuid,
    table: ResolvedTable,
    before: Values,
}

impl Save {
    pub(in crate::tables_data) async fn begin(
        tx: &mut Transaction<'_, Postgres>,
        table: &ResolvedTable,
        actor: Option<Uuid>,
        row: Option<i64>,
        changes: Option<&crate::catalog::shared::row_data::PhysicalRow<crate::catalog::shared::cell::Cell>>,
    ) -> Result<Option<Box<Self>>, Status> {
        let active = state::active(tx, table.schema_id).await?;
        if active.is_empty() { return Ok(None); }
        let id = table.table_definition_id;
        let mut keys = match row {
            Some(row) => state::ancestors(tx, (id, row)).await?,
            None => Vec::new(),
        };
        // A move changes both records.
        if let Some(changes) = changes
            && let Some((parent, column)) = parent(tx, id).await?
            && let Some(link) = changes.get(&column).and_then(|cell| cell.link_id())
            && !keys.contains(&(parent, link))
        {
            keys.extend(state::ancestors(tx, (parent, link)).await?);
        }
        let mut writer = None;
        for open in active.into_iter().filter(|open| keys.contains(&open.root())) {
            if Some(open.unlocked_by) != actor {
                return Err(crate::i18n::status_args(Code::FailedPrecondition, "server-protection-busy", &[
                    ("name", open.username), ("time", open.locks_at.to_jiff().to_string()),
                ]));
            }
            // Relocking waits for a save which has already started.
            let live: Option<bool> = sqlx::query_scalar(
                "SELECT locks_at > CURRENT_TIMESTAMP FROM record_unlocks WHERE id = $1 FOR SHARE"
            ).bind(open.id).fetch_optional(&mut **tx).await.map_err(internal)?;
            if live != Some(true) {
                let (table, row) = open.root();
                return Err(at_row(tx, table, row, refused()).await);
            }
            writer = Some(open.unlocked_by);
        }
        let Some(actor) = writer else { return Ok(None) };
        let before = if let Some(row) = row {
            let source = table_source::load(&mut **tx, id).await?;
            values(tx, table, &source, row).await?
        } else {
            Values::new()
        };
        Ok(Some(Box::new(Self { actor, table: table.clone(), before })))
    }

    pub(in crate::tables_data) async fn finish(
        self, tx: &mut Transaction<'_, Postgres>, row: i64, revision: i64, mutation: crate::capabilities::RowMutation,
    ) -> Result<(), Status> {
        let table = &self.table;
        let after = if mutation == crate::capabilities::RowMutation::Delete {
            Values::new()
        } else {
            let source = table_source::load(&mut **tx, table.table_definition_id).await?;
            values(tx, table, &source, row).await?
        };
        let changes = changes(&self.before, &after);
        let changes = changes.iter()
            .map(|c| json!({"column":c.column,"before":c.before,"after":c.after}))
            .collect::<Vec<_>>();
        record_row_audit_event(tx, RowAuditEventSpec {
            schema_id: table.schema_id,
            table_definition_id: Some(table.table_definition_id),
            row_id: Some(row),
            actor_id: Some(self.actor),
            event_kind: RowAuditEventKind::UnlockedChange,
            row_revision: Some(revision),
            version_number: None,
            reason: String::new(),
            details: json!({"changes":changes}),
        }).await?;
        Ok(())
    }
}

pub(in crate::tables_data) async fn disclose(
    db: &mut PgConnection,
    role: &str,
    events: &mut [RowAuditEventRecord],
) -> Result<(), Status> {
    let mut access = BTreeMap::new();
    for record in events {
        let event = &mut record.event;
        let Some(table) = event.table_definition_id else { continue };
        if !access.contains_key(&table) {
            access.insert(table, readable(db, role, table).await?);
        }
        if !access[&table] {
            record.actor_name.clear();
            if matches!(event.event_kind, RowAuditEventKind::RecordUnlocked | RowAuditEventKind::RecordRelocked
                | RowAuditEventKind::UnlockedChange | RowAuditEventKind::IssuedCopied)
            {
                event.details = json!({});
            }
            continue;
        }
        if let Some(reasons) = event
            .details
            .get_mut("reasons")
            .and_then(Value::as_array_mut)
        {
            for reason in reasons {
                if let Some(table) = reason.get("source").and_then(|s| s["table_definition_id"].as_i64())
                    && !readable(db, role, table).await?
                {
                    if let Some(map) = reason.as_object_mut() {
                        map.remove("source");
                    }
                }
            }
        }
    }
    Ok(())
}
