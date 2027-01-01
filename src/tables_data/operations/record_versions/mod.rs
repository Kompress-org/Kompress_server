//! A named capture is an immutable list of shared states and their relationships.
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
use sqlx::{PgPool, Postgres, Transaction};
use std::collections::BTreeSet;
use tonic::{Code, Status};
use uuid::Uuid;

fn stale() -> Status {
    crate::i18n::status(Code::FailedPrecondition, "server-version-stale")
}

#[derive(sqlx::FromRow)]
struct Header {
    id: i64,
    number: i64,
    name: String,
    created_at: jiff_sqlx::Timestamp,
    actor_name: String,
    root_table_name: String,
    row_id: i64,
    member_tables: Vec<i64>,
}

impl Header {
    fn info(self) -> wire::RecordVersionInfo {
        wire::RecordVersionInfo {
            version_id: self.id,
            number: self.number,
            name: self.name,
            created_at: Some(wire::record_timestamp(self.created_at.to_jiff())),
            actor: self.actor_name,
            root_table_name: self.root_table_name,
            root_id: self.row_id,
        }
    }

    async fn authorize(&self, conn: &mut sqlx::PgConnection, role: &str) -> Result<(), Status> {
        for &id in &self.member_tables {
            rbac::guard::authorize_catalogue_read_on(conn, role, id).await?;
        }
        Ok(())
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
    let rows = sqlx::query_as::<_, Header>(
        "SELECT id, number, name, created_at, actor_name, root_table_name, row_id, member_tables
         FROM record_versions WHERE schema_id = $1 AND id IN (
             SELECT m.snapshot_id FROM record_states s JOIN record_version_members m ON m.state_id = s.id
             WHERE s.table_definition_id = $2 AND s.row_id = $3
         ) ORDER BY id DESC",
    )
    .bind(scope)
    .bind(table)
    .bind(input.id)
    .fetch_all(db)
    .await
    .map_err(database)?;
    let mut conn = db.acquire().await.map_err(database)?;
    let tables = rows.iter().flat_map(|row| row.member_tables.iter().copied()).collect::<BTreeSet<_>>();
    let tables = Vec::from_iter(tables);
    let allowed = rbac::guard::readable_table_definitions(&mut *conn, role, &tables).await?;
    let (manual, buttons) = actions(&mut conn, table, scope).await?;
    Ok(wire::RecordVersionList {
        versions: rows
            .into_iter()
            .filter(|row| row.member_tables.iter().all(|id| allowed.contains(id)))
            .map(Header::info)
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
    let header = sqlx::query_as::<_, Header>(
        "SELECT id, number, name, created_at, actor_name, root_table_name, row_id, member_tables
         FROM record_versions WHERE schema_id = $1 AND id = $4 AND EXISTS (
             SELECT 1 FROM record_states s JOIN record_version_members m ON m.state_id = s.id
             WHERE s.table_definition_id = $2 AND s.row_id = $3 AND m.snapshot_id = $4
         )",
    ).bind(scope).bind(table).bind(input.id).bind(input.version_id)
        .fetch_optional(&mut *tx).await.map_err(database)?.ok_or_else(super::record_fields::missing)?;
    header.authorize(&mut tx, role).await?;
    capture::reopen(&mut tx, header.id, table, input.id).await
}

#[derive(Clone, Copy)]
enum Trigger<'a> {
    Manual {
        revision: i64,
        operation: Uuid,
        role: &'a str,
        token: &'a str,
    },
    Event,
}

#[derive(sqlx::FromRow)]
struct PriorRequest {
    #[sqlx(flatten)]
    header: Header,
    schema_id: i64,
    table_id: i64,
    source_revision: i64,
    review_token: String,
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
            "SELECT id, number, name, created_at, actor_name, schema_id, table_id, row_id, source_revision,
                    member_tables, root_table_name, review_token
             FROM record_versions WHERE actor = $1 AND operation_id = $2",
        )
        .bind(actor)
        .bind(operation)
        .fetch_optional(&mut *tx)
        .await
        .map_err(database)?;
        if let Some(prior) = previous {
            if prior.schema_id != scope || prior.table_id != target.table_definition_id
                || prior.header.row_id != input.id || prior.source_revision != input.expected_revision
                || prior.header.name != name || prior.review_token != input.version_review_token
            {
                return Err(stale());
            }
            prior.header.authorize(&mut tx, role).await?;
            return Ok(prior.header.info());
        }
        let (manual, buttons) = actions(&mut tx, target.table_definition_id, scope).await?;
        if !manual && !buttons.contains(&name) {
            return Err(crate::i18n::status(Code::FailedPrecondition, "server-version-disabled"));
        }
        let trigger = Trigger::Manual {
            revision: input.expected_revision, operation, role, token: &input.version_review_token,
        };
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
    let (expected, operation, manual) = match trigger {
        Trigger::Manual { revision, operation, role, token } => {
            (Some(revision), Some(operation), Some((role, token)))
        }
        Trigger::Event => (None, None, None),
    };
    let snapshot = capture::graph(tx, scope, target, row, manual).await?;
    let revision = snapshot.graph.members[0].row_revision;
    if expected.is_some_and(|expected| expected != revision) {
        return Err(stale());
    }
    let tables = snapshot.graph
        .members
        .iter()
        .map(|member| member.table_id)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    let result = sqlx::query_as::<_, Header>(
        "INSERT INTO record_versions (schema_id, table_id, row_id, number, name, actor, operation_id,
                                      source_revision, root_table_name, actor_name, member_tables, review_token)
         SELECT $1, $2, $3, COALESCE(MAX(number), 0) + 1, $4, $5, $6, $7, $8,
                COALESCE((SELECT username FROM users WHERE id = $5),
                         NULLIF($5::uuid, '00000000-0000-0000-0000-000000000000')::text, ''), $9, $10
         FROM record_versions WHERE schema_id = $1 AND table_id = $2 AND row_id = $3
         ON CONFLICT DO NOTHING
         RETURNING id, number, name, created_at, actor_name, root_table_name, row_id, member_tables",
    )
    .bind(scope).bind(table).bind(row).bind(name).bind(actor).bind(operation)
    .bind(revision).bind(&target.table_name).bind(tables).bind(manual.map(|(_, token)| token))
    .fetch_optional(&mut **tx).await.map_err(database)?
    .ok_or_else(|| Status::aborted("Concurrent version request"))?;
    snapshot.persist(tx, result.id).await?;
    use crate::tables_data::audit_events::{record_audit_event, RecordAuditEventKind, RecordAuditEventSpec};
    record_audit_event(tx, RecordAuditEventSpec {
        schema_id: scope, table_definition_id: Some(table), row_id: Some(row),
        event_kind: RecordAuditEventKind::VersionSaved,
        actor_id: (!actor.is_nil()).then_some(actor), row_revision: Some(revision),
        version_number: Some(result.number), reason: name.to_owned(), details: serde_json::json!({}),
    }).await?;
    Ok(result.info())
}
