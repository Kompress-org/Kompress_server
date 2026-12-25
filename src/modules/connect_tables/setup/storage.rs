use std::collections::BTreeSet;

use common::proto::kompress::connect_tables as api;
use sqlx::{PgConnection, types::Json};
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
    def: &api::Connection,
    previous: &str,
) -> Result<Option<i64>, Status> {
    let name = if previous.is_empty() {
        &def.name
    } else {
        previous
    };
    let found: Option<(i64, i64)> = sqlx::query_as(
        "SELECT id, revision FROM table_connections
         WHERE schema_id = $1 AND lower(name) = lower($2) FOR UPDATE",
    )
    .bind(schema)
    .bind(name)
    .fetch_optional(conn)
    .await
    .map_err(database)?;
    match found {
        Some((id, revision)) if def.revision == revision => Ok(Some(id)),
        None if def.revision == 0 && previous.is_empty() => Ok(None),
        _ => Err(stale()),
    }
}

pub(super) async fn delete(
    conn: &mut PgConnection,
    schema: i64,
    request: &api::DeleteConnectionRequest,
) -> Result<(), Status> {
    let result = sqlx::query(
        "DELETE FROM table_connections WHERE schema_id = $1 AND lower(name) = lower($2) AND revision = $3",
    ).bind(schema).bind(&request.name).bind(request.revision).execute(conn).await.map_err(database)?;
    if result.rows_affected() != 1 {
        return Err(stale());
    }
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
