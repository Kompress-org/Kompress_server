//! Each capture is a closed protobuf graph. Reads never resolve today's links.
pub(crate) mod capture;
pub(crate) mod hook;

pub(crate) use hook::{configure, finish, store_hook};

use crate::auth::rbac;
use crate::catalog::shared::{
    table_resolution::{ResolvedTable, require_data_scope, resolve_visible_table},
};
use crate::error::database;
use crate::tables_data::write_transaction;
use common::proto::kompress::tables_data as wire;
use prost::Message;
use sqlx::{PgPool, Postgres, Transaction};
use std::collections::BTreeSet;
use tonic::{Code, Status};
use uuid::Uuid;

fn stale() -> Status {
    crate::i18n::status(Code::FailedPrecondition, "server-version-stale")
}

fn info(
    number: i64,
    name: String,
    time: jiff_sqlx::Timestamp,
    actor: String,
) -> wire::RecordVersionInfo {
    wire::RecordVersionInfo {
        number,
        name,
        actor,
        created_at: Some(wire::record_timestamp(time.to_jiff())),
    }
}

async fn actions(
    db: &mut sqlx::PgConnection,
    table: i64,
    scope: i64,
) -> Result<(bool, Vec<String>), Status> {
    Ok(sqlx::query_as(
        "SELECT manual, buttons FROM record_version_hooks WHERE table_id = $1 AND schema_id = $2",
    ).bind(table).bind(scope).fetch_optional(db).await.map_err(database)?.unwrap_or_default())
}

pub(crate) async fn list(
    db: &PgPool,
    role: &str,
    table: i64,
    input: wire::GetTableDataRequest,
) -> Result<wire::RecordVersionList, Status> {
    let scope = require_data_scope(db, &input.profile_name).await?;
    let rows = sqlx::query_as::<_, (i64, String, jiff_sqlx::Timestamp, String, Vec<i64>)>(
        "SELECT number, name, created_at, actor_name, member_tables FROM record_versions
         WHERE schema_id = $1 AND table_id = $2 AND row_id = $3 ORDER BY number DESC",
    )
    .bind(scope)
    .bind(table)
    .bind(input.id)
    .fetch_all(db)
    .await
    .map_err(database)?;
    let mut conn = db.acquire().await.map_err(database)?;
    let tables = rows.iter().flat_map(|row| row.4.iter().copied()).collect::<BTreeSet<_>>();
    let tables = Vec::from_iter(tables);
    let allowed = rbac::guard::readable_table_definitions(&mut *conn, role, &tables).await?;
    let (manual, buttons) = actions(&mut conn, table, scope).await?;
    Ok(wire::RecordVersionList {
        versions: rows
            .into_iter()
            .filter(|row| row.4.iter().all(|id| allowed.contains(id)))
            .map(|(n, s, t, a, _)| info(n, s, t, a))
            .collect(),
        buttons,
        manual,
    })
}

pub(crate) async fn open(
    db: &PgPool,
    role: &str,
    table: i64,
    input: wire::GetRecordVersionRequest,
) -> Result<wire::RecordVersionGraph, Status> {
    let mut tx = db.begin().await.map_err(database)?;
    let scope = require_data_scope(&mut *tx, &input.profile_name).await?;
    let data = sqlx::query_scalar::<_,Vec<u8>>(
        "SELECT graph FROM record_versions WHERE schema_id = $1 AND table_id = $2 AND row_id = $3 AND number = $4",
    ).bind(scope).bind(table).bind(input.id).bind(input.version).fetch_optional(&mut *tx).await.map_err(database)?
        .ok_or_else(super::record_fields::missing)?;
    capture::open(&mut tx, role, &data).await
}

#[derive(Clone, Copy)]
enum Trigger<'a> {
    Manual {
        revision: i64,
        operation: Uuid,
        role: &'a str,
    },
    Event,
}

#[derive(sqlx::FromRow)]
struct PriorRequest {
    number: i64,
    name: String,
    created_at: jiff_sqlx::Timestamp,
    actor_name: String,
    schema_id: i64,
    table_id: i64,
    row_id: i64,
    source_revision: i64,
    member_tables: Vec<i64>,
}

pub(crate) async fn manual(
    db: &PgPool,
    actor: Uuid,
    role: &str,
    input: wire::CreateRecordVersionRequest,
) -> Result<wire::RecordVersionInfo, Status> {
    let name = hook::name(&input.name)?;
    let operation = Uuid::parse_str(&input.operation_id).map_err(|_| stale())?;
    if input.id < 1 || input.expected_revision < 1 || operation.is_nil() {
        return Err(stale());
    }
    write_transaction::retry(|| async {
        let mut tx = write_transaction::begin(db).await?;
        let scope = require_data_scope(&mut *tx, &input.profile_name).await?;
        let target = resolve_visible_table(&mut *tx, &input.profile_name, &input.table_name).await?;
        rbac::guard::authorize_catalogue_on(
            &mut tx, role, target.table_definition_id, rbac::action::UPDATE,
        ).await?;
        let previous = sqlx::query_as::<_, PriorRequest>(
            "SELECT number, name, created_at, actor_name, schema_id, table_id, row_id, source_revision, member_tables
             FROM record_versions WHERE actor = $1 AND operation_id = $2",
        )
        .bind(actor)
        .bind(operation)
        .fetch_optional(&mut *tx)
        .await
        .map_err(database)?;
        if let Some(prior) = previous {
            if prior.schema_id != scope || prior.table_id != target.table_definition_id
                || prior.row_id != input.id || prior.source_revision != input.expected_revision
                || prior.name != name
            {
                return Err(stale());
            }
            for id in prior.member_tables {
                rbac::guard::authorize_catalogue_read_on(&mut tx, role, id).await?;
            }
            return Ok(info(prior.number, prior.name, prior.created_at, prior.actor_name));
        }
        let (manual, buttons) = actions(&mut tx, target.table_definition_id, scope).await?;
        if !manual && !buttons.contains(&name) {
            return Err(crate::i18n::status(Code::FailedPrecondition, "server-version-disabled"));
        }
        let trigger = Trigger::Manual { revision: input.expected_revision, operation, role };
        let result = save(&mut tx, scope, &target, input.id, &name, actor, trigger).await?;
        tx.commit().await.map_err(database)?;
        Ok(result)
    }).await
}

async fn save(
    tx: &mut Transaction<'_, Postgres>,
    scope: i64,
    target: &ResolvedTable,
    row: i64,
    name: &str,
    actor: Uuid,
    trigger: Trigger<'_>,
) -> Result<wire::RecordVersionInfo, Status> {
    let table = target.table_definition_id;
    let (expected, operation, role) = match trigger {
        Trigger::Manual {
            revision,
            operation,
            role,
        } => (Some(revision), Some(operation), Some(role)),
        Trigger::Event => (None, None, None),
    };
    let (graph, revision) = capture::graph(tx, scope, target, row, role).await?;
    if expected.is_some_and(|expected| expected != revision) {
        return Err(stale());
    }
    let tables = graph
        .members
        .iter()
        .map(|member| member.table_id)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    let bytes = graph.encode_to_vec();
    let result = sqlx::query_as::<_, (i64, jiff_sqlx::Timestamp, String)>(
        "INSERT INTO record_versions (schema_id, table_id, row_id, number, name, actor, operation_id, source_revision, graph, actor_name, member_tables)
         SELECT $1, $2, $3, COALESCE(MAX(number), 0) + 1, $4, $5, $6, $7, $8,
                COALESCE((SELECT username FROM users WHERE id = $5), $5::uuid::text), $9
         FROM record_versions WHERE schema_id = $1 AND table_id = $2 AND row_id = $3
         ON CONFLICT DO NOTHING RETURNING number, created_at, actor_name",
    )
    .bind(scope).bind(table).bind(row).bind(name).bind(actor).bind(operation)
    .bind(revision).bind(bytes).bind(tables)
    .fetch_optional(&mut **tx).await.map_err(database)?
    .ok_or_else(|| Status::aborted("Concurrent version request"))?;
    use crate::tables_data::audit_events::{record_row_audit_event, RowAuditEventKind, RowAuditEventSpec};
    record_row_audit_event(tx, RowAuditEventSpec {
        schema_id: scope, table_definition_id: Some(table), row_id: Some(row),
        event_kind: RowAuditEventKind::VersionSaved,
        actor_id: (!actor.is_nil()).then_some(actor), row_revision: Some(revision),
        version_number: Some(result.0), reason: name.to_owned(), details: serde_json::json!({}),
    }).await?;
    Ok(info(result.0, name.to_owned(), result.1, result.2))
}
