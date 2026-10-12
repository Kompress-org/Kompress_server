use std::collections::BTreeMap;

use common::proto::komp_ac::inventory_valuation as api;
use sqlx::{Postgres, Row, Transaction};
use tonic::Status;

use super::calculation::SourceDependency;
use super::documents::SourceEvidence;
use super::model::{Event, EventId};
use super::operation_model::PreparedEvent;
use crate::auth::rbac;

pub(super) async fn load(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    pool: i64,
    role: &str,
    events: &[Event],
    prepared: Option<(&[PreparedEvent], i64, &str)>,
) -> Result<BTreeMap<EventId, api::MovementEvidence>, Status> {
    let ids: Vec<i64> = events.iter().map(|event| event.id.0).collect();
    let rows = sqlx::query(
        "SELECT id, operation_id, external_identity, source_snapshot FROM inventory_events
         WHERE schema_id = $1 AND pool_id = $2 AND id = ANY($3)",
    )
    .bind(schema)
    .bind(pool)
    .bind(&ids)
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let mut saved = BTreeMap::new();
    for row in rows {
        let id: i64 = row.try_get("id").map_err(crate::error::internal)?;
        let operation: i64 = row
            .try_get("operation_id")
            .map_err(crate::error::internal)?;
        let reference: Option<String> = row
            .try_get("external_identity")
            .map_err(crate::error::internal)?;
        let snapshot: serde_json::Value = row
            .try_get("source_snapshot")
            .map_err(crate::error::internal)?;
        let source: Option<SourceEvidence> =
            serde_json::from_value(snapshot.get("source").cloned().ok_or_else(|| {
                crate::i18n::status(tonic::Code::DataLoss, "server-7479649697cc")
            })?)
            .map_err(|_| crate::i18n::status(tonic::Code::DataLoss, "server-d578baf37d53"))?;
        let reason = snapshot
            .get("reason")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| crate::i18n::status(tonic::Code::DataLoss, "server-05da19d2a161"))?
            .to_owned();
        saved.insert(
            EventId(id),
            (source, operation, reason, reference.unwrap_or_default()),
        );
    }
    let mut tables = BTreeMap::new();
    let mut result = BTreeMap::new();
    for event in events {
        let (source, operation, reason, reference) = match saved.remove(&event.id) {
            Some(value) => value,
            None => {
                let (drafts, operation, reason) = prepared.ok_or_else(|| {
                    crate::i18n::status(tonic::Code::DataLoss, "server-746e4e9b8230")
                })?;
                let draft = drafts
                    .iter()
                    .find(|draft| draft.event.id == event.id)
                    .ok_or_else(|| {
                        crate::i18n::status(tonic::Code::DataLoss, "server-746e4e9b8230")
                    })?;
                (
                    draft.source.clone(),
                    operation,
                    reason.to_owned(),
                    draft.external_identity.clone().unwrap_or_default(),
                )
            }
        };
        let (line, header) = if let Some(source) = source {
            let line = Some(record(tx, schema, role, &source.line, &mut tables).await?);
            let header = match &source.header {
                Some(header) => Some(record(tx, schema, role, header, &mut tables).await?),
                None => None,
            };
            (line, header)
        } else {
            (None, None)
        };
        result.insert(
            event.id,
            api::MovementEvidence {
                line,
                header,
                operation_id: operation.to_string(),
                reason,
                external_reference: reference,
            },
        );
    }
    Ok(result)
}

async fn record(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    role: &str,
    source: &SourceDependency,
    tables: &mut BTreeMap<i64, api::TableReference>,
) -> Result<api::SourceRecord, Status> {
    let id = source.source.table_id;
    if !tables.contains_key(&id) {
        rbac::authorize_catalogue_read_on(&mut **tx, role, id).await?;
        let (profile_name, name): (String, String) = sqlx::query_as(
            "SELECT profile.name, definition.table_name FROM table_definitions definition
             JOIN schemas profile ON profile.id = definition.schema_id
             WHERE definition.id = $1 AND definition.schema_id = $2 AND definition.deleted = FALSE",
        )
        .bind(id)
        .bind(schema)
        .fetch_optional(&mut **tx)
        .await
        .map_err(crate::error::internal)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::DataLoss, "server-92d1c3609afe"))?;
        tables.insert(
            id,
            api::TableReference {
                id: id.to_string(),
                profile_name,
                name,
            },
        );
    }
    Ok(api::SourceRecord {
        table: tables.get(&id).cloned(),
        row_id: source.source.row_id.to_string(),
        accepted_revision: source.revision.to_string(),
    })
}
