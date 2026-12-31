use super::*;
use crate::tables_data::audit_events::{RowAuditEventKind, RowAuditEventRecord};
use serde_json::{Value, json};

pub(in crate::tables_data) async fn disclose(
    db: &mut PgConnection,
    role: &str,
    events: &mut [RowAuditEventRecord],
) -> Result<(), Status> {
    for record in events {
        let event = &mut record.event;
        if !matches!(
            event.event_kind,
            RowAuditEventKind::RecordUnlocked | RowAuditEventKind::IssuedCopied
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
