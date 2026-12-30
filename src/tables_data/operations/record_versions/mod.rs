//! Named history is independent of source generation counters.
//! Each capture is a closed protobuf graph. Reads never resolve today's links.
mod capture;
mod hook;

use crate::auth::rbac;
use crate::catalog::shared::{
    column_mapping::load_table_column_mappings,
    table_resolution::{ResolvedTable, require_data_scope, resolve_visible_table},
};
use crate::error::{database, internal};
use crate::tables_data::write_transaction;
use common::proto::kompress::tables_data as wire;
use prost::Message;
use sqlx::{PgPool, Postgres, Transaction, types::Json};
use std::collections::{BTreeMap, BTreeSet};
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
) -> Result<Vec<hook::Action>, Status> {
    let script = sqlx::query_scalar::<_, String>(
        "SELECT script FROM record_version_hooks WHERE table_id = $1 AND schema_id = $2",
    )
    .bind(table)
    .bind(scope)
    .fetch_optional(db)
    .await
    .map_err(database)?
    .unwrap_or_default();
    hook::parse(&script)
}

pub(crate) async fn list(
    db: &PgPool,
    table: i64,
    input: wire::GetTableDataRequest,
) -> Result<wire::RecordVersionList, Status> {
    let scope = require_data_scope(db, &input.profile_name).await?;
    let rows = sqlx::query_as::<_, (i64, String, jiff_sqlx::Timestamp, String)>(
        "SELECT number, name, created_at, actor_name FROM record_versions
         WHERE schema_id = $1 AND table_id = $2 AND row_id = $3 ORDER BY number DESC",
    )
    .bind(scope)
    .bind(table)
    .bind(input.id)
    .fetch_all(db)
    .await
    .map_err(database)?;
    let mut conn = db.acquire().await.map_err(database)?;
    let actions = actions(&mut conn, table, scope).await?;
    let manual = actions.contains(&hook::Action::Manual);
    let buttons = actions
        .into_iter()
        .filter_map(|a| match a {
            hook::Action::Button(name) => Some(name),
            _ => None,
        })
        .collect();
    Ok(wire::RecordVersionList {
        versions: rows
            .into_iter()
            .map(|(n, s, t, a)| info(n, s, t, a))
            .collect(),
        buttons,
        manual,
    })
}

pub(crate) async fn open(
    db: &PgPool,
    role: &str,
    table: i64,
    input: wire::GetTableDataVersionRequest,
) -> Result<wire::RecordVersionGraph, Status> {
    let mut tx = db.begin().await.map_err(database)?;
    let scope = require_data_scope(&mut *tx, &input.profile_name).await?;
    let data = sqlx::query_scalar::<_,Vec<u8>>(
        "SELECT graph FROM record_versions WHERE schema_id = $1 AND table_id = $2 AND row_id = $3 AND number = $4",
    ).bind(scope).bind(table).bind(input.id).bind(input.version).fetch_optional(&mut *tx).await.map_err(database)?
        .ok_or_else(super::row_history::missing)?;
    let graph =
        wire::RecordVersionGraph::decode(data.as_slice()).map_err(crate::error::data_loss)?;
    let ids = graph
        .members
        .iter()
        .map(|m| m.table_id)
        .collect::<BTreeSet<_>>();
    // Links, calculations and overrides may also expose related values.
    // Refuse the whole graph if access to any member has been revoked.
    for id in ids {
        rbac::guard::authorize_catalogue_read_on(&mut tx, role, id).await?;
    }
    Ok(graph)
}

pub(crate) async fn configure(
    db: &PgPool,
    mut input: wire::VersionHook,
    write: bool,
) -> Result<wire::VersionHook, Status> {
    let mut tx = db.begin().await.map_err(database)?;
    let scope = require_data_scope(&mut *tx, &input.profile_name).await?;
    let target = resolve_visible_table(&mut *tx, &input.profile_name, &input.table_name).await?;
    let table = target.table_definition_id;
    if write {
        sqlx::query("SELECT id FROM active_table_definitions WHERE id = $1 FOR UPDATE")
            .bind(table)
            .execute(&mut *tx)
            .await
            .map_err(database)?;
        let actions = hook::parse(&input.script)?;
        let columns = load_table_column_mappings(&mut *tx, table, &[])
            .await
            .map_err(internal)?;
        let bindings = hook::bind(&actions, &columns)?;
        let revision = sqlx::query_scalar::<_, i64>(
            "SELECT revision FROM record_version_hooks WHERE table_id = $1 AND schema_id = $2",
        )
        .bind(table)
        .bind(scope)
        .fetch_optional(&mut *tx)
        .await
        .map_err(database)?
        .unwrap_or_default();
        if input.revision != revision {
            return Err(stale());
        }
        input.revision = sqlx::query_scalar(
            "INSERT INTO record_version_hooks (table_id, revision, script, bindings, schema_id) VALUES ($1, 1, $2, $3, $4)
             ON CONFLICT (table_id, schema_id) DO UPDATE SET revision = record_version_hooks.revision + 1,
                 script = EXCLUDED.script, bindings = EXCLUDED.bindings RETURNING revision",
        ).bind(table).bind(&input.script).bind(Json(bindings)).bind(scope).fetch_one(&mut *tx).await.map_err(database)?;
        tx.commit().await.map_err(database)?;
    } else {
        (input.revision, input.script) = sqlx::query_as(
            "SELECT revision, script FROM record_version_hooks WHERE table_id = $1 AND schema_id = $2",
        ).bind(table).bind(scope).fetch_optional(&mut *tx).await.map_err(database)?.unwrap_or_default();
    }
    Ok(input)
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
            "SELECT number, name, created_at, actor_name, schema_id, table_id, row_id, source_revision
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
            return Ok(info(prior.number, prior.name, prior.created_at, prior.actor_name));
        }
        let actions = actions(&mut tx, target.table_definition_id, scope).await?;
        if !actions.iter().any(|action| match action {
            hook::Action::Manual => true,
            hook::Action::Button(label) => label == &name,
            hook::Action::Event(..) => false,
        }) {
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
    if graph.encoded_len() > 15 * 1024 * 1024 {
        return Err(crate::i18n::status(
            Code::ResourceExhausted,
            "server-version-limit",
        ));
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
    Ok(info(result.0, name.to_owned(), result.1, result.2))
}

#[derive(sqlx::FromRow)]
struct Pending {
    table_id: i64,
    row_id: i64,
    scope: i64,
    schema_id: i64,
    schema_name: String,
    table_name: String,
    is_global: bool,
    script: String,
    bindings: Json<hook::Bindings>,
}

pub(crate) async fn finish(
    tx: &mut Transaction<'_, Postgres>,
    actor: Option<Uuid>,
) -> Result<(), Status> {
    let active = sqlx::query_scalar::<_, bool>(
        "SELECT current_setting('kompress.version_events', true) IS NOT DISTINCT FROM 'on'",
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(database)?;
    if !active {
        return Ok(());
    }
    let pending = sqlx::query_as::<_, Pending>(
        "SELECT e.table_id, e.row_id, h.schema_id AS scope, d.schema_id, s.name AS schema_name,
                d.table_name, d.is_global, h.script, h.bindings
         FROM pg_temp.record_version_events e
         JOIN record_version_hooks h ON h.table_id = e.table_id
         JOIN active_table_definitions d ON d.id = e.table_id AND (d.is_global OR d.schema_id = h.schema_id)
         JOIN schemas s ON s.id = d.schema_id
         WHERE h.bindings <> '{}'::jsonb AND e.final_row IS NOT NULL AND COALESCE((e.final_row->>'deleted')::boolean, false) = false
         ORDER BY e.table_id, e.row_id, h.schema_id",
    ).fetch_all(&mut **tx).await.map_err(database)?;
    for event in pending {
        let Pending {
            table_id: table,
            row_id: row,
            scope,
            schema_id,
            schema_name,
            table_name,
            is_global,
            script,
            bindings: Json(bindings),
        } = event;
        let ids = bindings
            .values()
            .copied()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        let entries = sqlx::query_as::<_, (i64, Option<String>, Option<String>)>(
            "SELECT c.id, e.initial ->> c.physical_name, e.final_row ->> c.physical_name
             FROM pg_temp.record_version_events e
             JOIN table_definition_columns c ON c.table_definition_id = e.table_id
             WHERE e.table_id = $1 AND e.row_id = $2 AND c.id = ANY($3)",
        )
        .bind(table)
        .bind(row)
        .bind(&ids)
        .fetch_all(&mut **tx)
        .await
        .map_err(database)?;
        // An unrelated edit should never start a Steel engine.
        if entries.len() == ids.len() && entries.iter().all(|(_, before, after)| before == after) {
            continue;
        }
        let changes = entries
            .into_iter()
            .map(|(id, old, new)| (id, (old, new)))
            .collect::<BTreeMap<_, _>>();
        let target = ResolvedTable {
            schema_id,
            schema_name,
            table_definition_id: table,
            table_name,
            is_global,
        };
        for name in hook::evaluate(script, bindings, changes).await? {
            save(
                tx,
                scope,
                &target,
                row,
                &name,
                actor.unwrap_or_else(Uuid::nil),
                Trigger::Event,
            )
            .await?;
        }
    }
    Ok(())
}
