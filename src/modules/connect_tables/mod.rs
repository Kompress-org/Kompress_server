use common::proto::kompress::connect_tables as api;

mod capability;
mod review;
mod setup;

pub(crate) use capability::ConnectTablesCapability;
pub(crate) use review::grpc::ReviewService;
pub(crate) use review::{
    Created, Direction, Held, Known, LinkedRow, Measure, Number, OpenRows, Person, Refusals, create, held, labels,
    look,
};
pub(crate) use setup::SetupService;

pub(crate) const ID: &str = "connect_tables";

fn row_path(group: &api::Group) -> impl DoubleEndedIterator<Item = &api::Column> {
    group.each.iter().chain(&group.through)
}

// Saving a record of these tables starts a following connection.
fn starts(def: &api::Connection) -> impl Iterator<Item = &api::Table> {
    let rows = def.groups.iter().filter(|group| group.each_of.is_none()).flat_map(row_path);
    let children = review::child_lookups(def).filter_map(|child| child.via.as_ref());
    std::iter::once(&def.source).chain(rows.chain(children).map(|column| &column.table)).flatten()
}

fn remaining(def: &api::Connection) -> Option<&api::Remaining> {
    def.groups.first()?.targets.first()?.pairs.iter().find_map(|pair| {
        match pair.value.as_ref()?.kind.as_ref()? {
            api::value::Kind::Remaining(rule) => Some(rule),
            _ => None,
        }
    })
}

// Ownership survives retirement. Only read the link, even when its table
// belongs to a profile the reviewer cannot open.
async fn linked_sources(db: &mut sqlx::PgConnection, column_id: i64) -> Result<String, tonic::Status> {
    use crate::catalog::{repo::columns, shared::table_source};
    let column = columns::by_id(&mut *db, column_id).await?
        .ok_or_else(|| crate::i18n::status(tonic::Code::FailedPrecondition, "server-connect-invalid"))?;
    let table = table_source::load(db, column.table_definition_id).await?;
    let name = table_source::quote(&column.physical_name);
    Ok(format!(
        "SELECT id, {name} AS source_id FROM {} WHERE NOT deleted AND {name} IS NOT NULL",
        table.read_sql()
    ))
}

#[derive(sqlx::FromRow)]
pub(crate) struct VersionLink {
    pub table: i64,
    pub row: i64,
    pub incoming: bool,
    pub main: bool,
    pub label: String,
}

/// A connection may run for each source line. The line and its document
/// both lead to the result. Shared matches never lead back to other users.
pub(crate) async fn version_links(
    conn: &mut sqlx::PgConnection,
    scope: i64,
    table: i64,
    row: i64,
    include_main: bool,
) -> Result<Vec<VersionLink>, tonic::Status> {
    sqlx::query_as(
        r#"WITH adjacent AS (
               SELECT e.target_table, e.target_id, false AS incoming, e.main, c.name
               FROM table_connection_version_links e JOIN table_connections c ON c.id = e.connection_id
               WHERE c.schema_id = $1 AND ($4 OR NOT e.main)
                 AND e.source_table = $2 AND e.source_id = $3
               UNION
               SELECT e.target_table, e.target_id, false, e.main, c.name
               FROM table_connections c JOIN table_connection_version_links e ON e.connection_id = c.id
               WHERE c.schema_id = $1 AND ($4 OR NOT e.main)
                 AND c.source_id = $2 AND e.root_id = $3
               UNION
               SELECT s.table_id, s.row_id, true, true, c.name
               FROM table_connection_version_links e JOIN table_connections c ON c.id = e.connection_id
               CROSS JOIN LATERAL (VALUES (c.source_id, e.root_id), (e.source_table, e.source_id)) s(table_id, row_id)
               WHERE $4 AND e.main AND c.schema_id = $1 AND e.target_table = $2 AND e.target_id = $3
           )
           SELECT a.target_table AS "table", a.target_id AS "row", a.incoming, a.main, a.name AS label
           FROM adjacent a JOIN active_table_definitions d ON d.id = a.target_table
           WHERE d.schema_id = $1 OR d.is_global
           ORDER BY a.target_table, a.target_id, a.incoming, a.main, a.name"#,
    )
    .bind(scope).bind(table).bind(row).bind(include_main)
    .fetch_all(conn).await.map_err(crate::error::database)
}
