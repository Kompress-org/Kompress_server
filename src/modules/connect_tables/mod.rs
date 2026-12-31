use crate::tables_data::row_locks::RowLockRecord;
use common::proto::kompress::connect_tables as api;

mod capability;
mod review;
mod setup;

pub(crate) use capability::ConnectTablesCapability;
pub(crate) use review::{following, lock_owner, protection};
pub(crate) use review::grpc::ReviewService;
pub(crate) use review::{
    Created, Direction, Held, Known, LinkedRow, Measure, Number, OpenRows, Person, Refusals, create, held, labels,
    look,
};
pub(crate) use setup::SetupService;

pub(crate) const ID: &str = "connect_tables";

/// The lock an issue leaves on the source, with the connection that made the document. It stays
/// when a change of setup drops the review.
pub(crate) fn issued(lock: &RowLockRecord) -> Option<(i64, (i64, i64))> {
    if lock.owner_module != ID { return None; }
    let (connection, document) = lock.owner_ref.strip_prefix("sealed:")?.split_once(':')?;
    Some((connection.parse().ok()?, review::parse_owner(document)?))
}

/// Everything the issued document took from this record. Calculated values are not locked, but
/// nobody can type over them either.
pub(crate) async fn issued_columns(db: &mut sqlx::PgConnection, lock: &RowLockRecord) -> Result<Vec<String>, tonic::Status> {
    let Some((connection, _)) = issued(lock) else { return Ok(Vec::new()) };
    sqlx::query_scalar(
        "SELECT f.physical_name FROM table_connection_columns i JOIN table_definition_columns f ON f.id = i.column_id
         WHERE i.connection_id = $1 AND f.table_definition_id = $2 ORDER BY f.ordinal",
    )
    .bind(connection).bind(lock.table_definition_id)
    .fetch_all(db).await.map_err(crate::error::database)
}

/// The issued document that holds this row: a posting it finished, or a line it was made from.
pub(crate) fn held_by(lock: &RowLockRecord) -> Option<(i64, i64)> {
    if lock.owner_module != ID { return None; }
    let document = lock.owner_ref.strip_prefix("issued:").or_else(|| lock.owner_ref.strip_prefix("taken:"))?;
    review::parse_owner(document)
}

// A draft may already have column locks when its invoice mapping is installed.
// Only its own following connection can release the mapped header date.
pub(crate) async fn editable_issue_date(
    db: &mut sqlx::PgConnection,
    lock: &RowLockRecord,
) -> Result<Option<String>, tonic::Status> {
    let Some((connection, source)) = review::lock_owner(lock) else { return Ok(None) };
    let table = lock.table_definition_id;
    let Some(id) = crate::modules::einvoicing::issue_date_column(db, table).await? else { return Ok(None) };
    let Some(field) = crate::catalog::repo::columns::by_id(&mut *db, id).await? else { return Ok(None) };
    if field.field_type != common::field_type::FieldType::Date {
        return Ok(None);
    }
    let editable: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM table_connection_reviews
         WHERE connection_id = $1 AND source_id = $2 AND target_table = $3 AND target_id = $4
           AND taken->>'sealed' = 'false')",
    )
    .bind(connection).bind(source).bind(table).bind(lock.row_id)
    .fetch_one(db).await.map_err(crate::error::database)?;
    Ok(editable.then_some(field.physical_name))
}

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
               SELECT e.target_table, e.target_id, false AS incoming, e.main, e.connection_name AS name
               FROM table_connection_version_links e
               WHERE e.schema_id = $1 AND ($4 OR NOT e.main)
                 AND ((e.source_table = $2 AND e.source_id = $3) OR (e.root_table = $2 AND e.root_id = $3))
               UNION
               SELECT s.table_id, s.row_id, true, true, e.connection_name
               FROM table_connection_version_links e
               CROSS JOIN LATERAL (VALUES (e.root_table, e.root_id), (e.source_table, e.source_id)) s(table_id, row_id)
               WHERE $4 AND e.main AND e.schema_id = $1 AND e.target_table = $2 AND e.target_id = $3
           )
           SELECT a.target_table AS "table", a.target_id AS "row", a.incoming, a.main, a.name AS label
           FROM adjacent a JOIN active_table_definitions d ON d.id = a.target_table
           WHERE d.schema_id = $1 OR d.is_global
           ORDER BY a.target_table, a.target_id, a.incoming, a.main, a.name"#,
    )
    .bind(scope).bind(table).bind(row).bind(include_main)
    .fetch_all(conn).await.map_err(crate::error::database)
}
