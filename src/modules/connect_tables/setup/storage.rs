use std::collections::BTreeSet;

use common::proto::kompress::connect_tables as api;
use sqlx::{AssertSqlSafe, PgConnection, types::Json};
use tonic::{Code, Status};

use crate::error::{database, internal};

use super::{
    catalog::{Catalog, Mode},
    references::{self, Reference},
    require, validate,
};

fn stale() -> Status {
    crate::modules::stale_change(crate::i18n::status(Code::Aborted, "server-connect-stale"))
}

pub(super) async fn revision(
    conn: &mut PgConnection,
    schema: i64,
    name: &str,
    revision: i64,
    previous: &str,
) -> Result<Option<(i64, api::Connection)>, Status> {
    let found: Option<(i64, i64, Json<api::Connection>)> = sqlx::query_as(
        "SELECT id, revision, definition FROM table_connections
         WHERE schema_id = $1 AND lower(name) = lower($2) FOR UPDATE",
    )
    .bind(schema)
    .bind(if previous.is_empty() { name } else { previous })
    .fetch_optional(conn)
    .await
    .map_err(database)?;
    match found {
        Some((id, saved, Json(mut def))) if revision == saved => {
            def.revision = saved;
            Ok(Some((id, def)))
        }
        None if revision == 0 && previous.is_empty() => Ok(None),
        _ => Err(stale()),
    }
}

fn same_path(a: &api::Group, b: &api::Group) -> bool {
    a.each_of.as_ref().map(|c| c.id) == b.each_of.as_ref().map(|c| c.id)
        && super::super::row_path(a).map(|c| c.id).eq(super::super::row_path(b).map(|c| c.id))
}

fn keeps_drafts(saved: &api::Connection, next: &api::Connection) -> bool {
    fn created(group: &api::Group) -> BTreeSet<(&str, Option<i64>, Option<i64>)> {
        group.targets.iter().filter(|t| t.can_create)
            .map(|t| (t.key.as_str(), t.table.as_ref().map(|t| t.id), t.reached_by.as_ref().map(|c| c.id)))
            .collect()
    }

    next.follow
        && saved.source.as_ref().map(|t| t.id) == next.source.as_ref().map(|t| t.id)
        && saved.groups.first().map(|g| &g.key) == next.groups.first().map(|g| &g.key)
        && saved.groups.len() == next.groups.len()
        && saved.groups.iter().all(|group| next.groups.iter().any(|g| {
            g.key == group.key && g.main == group.main
                && same_path(g, group)
                && g.link_back.as_ref().map(|c| c.id) == group.link_back.as_ref().map(|c| c.id)
                && created(g) == created(group)
        }))
}

pub(super) async fn protect_links(
    conn: &mut PgConnection,
    id: i64,
    saved: &api::Connection,
    replacement: Option<&api::Connection>,
) -> Result<(), Status> {
    if saved.follow {
        for (target, link) in super::super::source_links(saved) {
            let column = require(&link.column)?;
            if replacement.is_some_and(|next| keeps_drafts(saved, next)
                && super::super::source_links(next).any(|(t, l)| {
                    t.key == target.key && l.column.as_ref().is_some_and(|c| c.id == column.id)
                }))
            {
                continue;
            }
            let links = super::super::linked_sources(conn, column.id).await?;
            if sqlx::query_scalar::<_, bool>(AssertSqlSafe(format!("SELECT EXISTS ({links})")))
                .fetch_one(&mut *conn).await.map_err(database)?
            {
                return Err(crate::i18n::status(Code::FailedPrecondition, "server-connect-in-use"));
            }
        }
        if replacement.is_some_and(|next| keeps_drafts(saved, next)) {
            return Ok(());
        }
        // Column locks have no freeze state to undo. A global draft can be
        // owned by a connection in any year.
        sqlx::query("DELETE FROM table_row_locks WHERE owner_module = $1 AND lock_level = 'columns'
                     AND owner_ref LIKE $2")
            .bind(super::super::ID).bind(format!("{id}:%"))
            .execute(&mut *conn).await.map_err(database)?;
        sqlx::query("DELETE FROM table_connection_reviews WHERE connection_id = $1")
            .bind(id).execute(conn).await.map_err(database)?;
        return Ok(());
    }
    for group in &saved.groups {
        let Some(back) = &group.link_back else { continue };
        if let Some(next) = replacement
            && require(&next.source)?.id == require(&saved.source)?.id
            && next.groups.iter().any(|g| {
                same_path(g, group)
                    && g.link_back.as_ref().is_some_and(|c| c.id == back.id)
            })
        {
            continue;
        }
        let links = super::super::linked_sources(conn, back.id).await?;
        let used: bool = sqlx::query_scalar(AssertSqlSafe(format!("SELECT EXISTS ({links})")))
            .fetch_one(&mut *conn).await.map_err(database)?;
        if used {
            return Err(crate::i18n::status(Code::FailedPrecondition, "server-connect-in-use"));
        }
    }
    Ok(())
}

pub(super) async fn delete(
    conn: &mut PgConnection,
    schema: i64,
    request: &api::DeleteConnectionRequest,
) -> Result<(), Status> {
    let (id, saved) = revision(conn, schema, &request.name, request.revision, "")
        .await?.ok_or_else(stale)?;
    protect_links(conn, id, &saved, None).await?;
    sqlx::query("DELETE FROM table_connections WHERE id = $1")
        .bind(id).execute(conn).await.map_err(database)?;
    Ok(())
}

pub(super) async fn read(
    conn: &mut PgConnection,
    schema: i64,
    name: Option<&str>,
) -> Result<Vec<api::Connection>, Status> {
    let rows: Vec<(String, String, i64, Json<api::Connection>)> = sqlx::query_as(
        "SELECT s.name, c.name, c.revision, c.definition
         FROM table_connections c JOIN schemas s ON s.id = c.schema_id
         WHERE c.schema_id = $1 AND ($2::text IS NULL OR lower(c.name) = lower($2))
         ORDER BY lower(c.name)",
    )
    .bind(schema)
    .bind(name)
    .fetch_all(&mut *conn)
    .await
    .map_err(database)?;
    let mut connections = Vec::new();
    for (profile, key, revision, Json(mut def)) in rows {
        def.profile = profile;
        def.name = key;
        def.revision = revision;
        let catalog = Catalog::resolve(conn, schema, &mut def, Mode::Existing).await?;
        // A structural edit can add a required column. Keep the definition
        // editable, but do not let it run until the new requirement is met.
        if name.is_some() {
            validate::check(&def, &catalog)?;
        }
        connections.push(def);
    }
    Ok(connections)
}

pub(super) fn identities(
    def: &mut api::Connection,
) -> Result<(BTreeSet<i64>, BTreeSet<i64>), Status> {
    let mut tables = BTreeSet::new();
    let mut columns = BTreeSet::new();
    references::visit(def, &mut |mut reference, _| {
        tables.insert(reference.table()?.id);
        if let Reference::Column(c) = reference {
            columns.insert(c.id);
        }
        Ok(())
    })?;
    Ok((tables, columns))
}

pub(super) async fn save(
    conn: &mut PgConnection,
    schema: i64,
    existing: Option<i64>,
    mut def: api::Connection,
) -> Result<api::Connection, Status> {
    let (tables, columns) = identities(&mut def)?;
    let source = require(&def.source)?.id;
    for (_, link) in super::super::source_links(&def) {
        let column = require(&link.column)?;
        let used: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM table_connections
             WHERE source_id = $1 AND id IS DISTINCT FROM $2 AND definition @> $3)",
        )
        .bind(source).bind(existing)
        .bind(serde_json::json!({"groups": [{"targets": [{"source_link": {"column": {"id": column.id}}}]}]}))
        .fetch_one(&mut *conn).await.map_err(database)?;
        if used {
            return Err(super::problem("server-connect-source-link", &column.name));
        }
    }
    let result = if let Some(id) = existing {
        sqlx::query_as::<_, (i64, i64)>(
            "UPDATE table_connections SET name = $3, source_id = $4, definition = $5,
                    revision = nextval('table_connection_revision')
             WHERE schema_id = $1 AND id = $2 AND revision = $6 RETURNING id, revision",
        )
        .bind(schema)
        .bind(id)
        .bind(&def.name)
        .bind(source)
        .bind(Json(&def))
        .bind(def.revision)
        .fetch_optional(&mut *conn)
        .await
    } else {
        sqlx::query_as::<_, (i64, i64)>(
            "INSERT INTO table_connections (schema_id, name, source_id, definition)
             VALUES ($1, $2, $3, $4) RETURNING id, revision",
        )
        .bind(schema)
        .bind(&def.name)
        .bind(source)
        .bind(Json(&def))
        .fetch_optional(&mut *conn)
        .await
    };
    let (id, revision) = result
        .map_err(|error| {
            if error
                .as_database_error()
                .is_some_and(|db| db.is_unique_violation())
            {
                stale()
            } else {
                database(error)
            }
        })?
        .ok_or_else(stale)?;
    if existing.is_some() {
        sqlx::query("DELETE FROM table_connection_tables WHERE connection_id = $1")
            .bind(id)
            .execute(&mut *conn)
            .await
            .map_err(internal)?;
        sqlx::query("DELETE FROM table_connection_columns WHERE connection_id = $1")
            .bind(id)
            .execute(&mut *conn)
            .await
            .map_err(internal)?;
    }
    sqlx::query("INSERT INTO table_connection_tables (connection_id, table_id) SELECT $1, unnest($2::bigint[])")
        .bind(id).bind(Vec::from_iter(tables)).execute(&mut *conn).await.map_err(database)?;
    sqlx::query("INSERT INTO table_connection_columns (connection_id, column_id) SELECT $1, unnest($2::bigint[])")
        .bind(id).bind(Vec::from_iter(columns)).execute(conn).await.map_err(database)?;
    def.revision = revision;
    Ok(def)
}
