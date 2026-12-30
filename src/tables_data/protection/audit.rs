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

pub(super) async fn record(
    tx: &mut Transaction<'_, Postgres>,
    table: &ResolvedTable,
    row: i64,
    revision: i64,
    actor: Uuid,
    pass: &Pass,
    changes: Vec<DuplicateValueChange>,
) -> Result<(), Status> {
    let mut reasons = Vec::new();
    for reason in &pass.review.reasons {
        if !reason.public.columns.is_empty()
            && pass.inserted.get().is_none()
            && !changes
                .iter()
                .any(|c| reason.public.columns.contains(&c.column))
        {
            continue;
        }
        let mut detail = json!({"cause":reason.owner.policy().0.as_str_name()});
        if let Some((id, row)) = reason.owner.source() {
            let source = table_source::load(&mut **tx, id).await?;
            detail["source"] = json!({"table_definition_id":id,"profile_name":source.schema,"table_name":source.relation,"id":row});
        }
        reasons.push(detail);
    }
    let changes = changes
        .iter()
        .map(|c| json!({"column":c.column,"before":c.before,"after":c.after}))
        .collect::<Vec<_>>();
    record_row_audit_event(
        tx,
        RowAuditEventSpec {
            schema_id: table.schema_id,
            table_definition_id: Some(table.table_definition_id),
            row_id: Some(row),
            actor_id: Some(actor),
            event_kind: RowAuditEventKind::ProtectedChange,
            row_revision: Some(revision),
            version_number: None,
            reason: String::new(),
            details: json!({"reasons":reasons,"changes":changes}),
        },
    )
    .await?;
    Ok(())
}

pub(in crate::tables_data) async fn disclose(
    db: &mut PgConnection,
    role: &str,
    events: &mut [RowAuditEventRecord],
) -> Result<(), Status> {
    for record in events {
        let event = &mut record.event;
        if !matches!(
            event.event_kind,
            RowAuditEventKind::ProtectedChange | RowAuditEventKind::IssuedCopied
        ) {
            continue;
        }
        let Some(table) = event.table_definition_id else {
            event.details = json!({});
            continue;
        };
        if !readable(db, role, table).await? {
            event.details = json!({});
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
