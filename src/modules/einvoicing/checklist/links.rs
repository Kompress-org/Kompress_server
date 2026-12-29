//! The columns of year tables that can link to a received document, a VAT row
//! or a line. They are found in the catalogue by what they point to, so a
//! renamed column, a new one or a new table counts at once.

use sqlx::{PgConnection, Postgres, QueryBuilder};
use tonic::Status;

use super::tables::Received;
use crate::catalog::shared::schema_qualifier::qualified_table_name;
use crate::catalog::shared::table_resolution::GLOBAL_SCHEMA_NAME;
use crate::catalog::shared::table_source::{self, quote};

pub(in crate::modules::einvoicing) struct LinkColumn {
    pub id: i64,
    pub name: String,
    pub table: i64,
    pub table_name: String,
    pub profile: String,
    /// The received table it points to.
    pub target: i64,
    physical: String,
    relation: String,
}

/// Every year counts, because whoever may read the inbox sees every year in the
/// list of profiles. Shared tables never do. A column that only shows the link
/// of another record is left out, because that record counts itself.
pub(in crate::modules::einvoicing) async fn columns(
    connection: &mut PgConnection,
    received: &[Received],
) -> Result<Vec<LinkColumn>, Status> {
    let targets = received
        .iter()
        .flat_map(|received| received.parts.iter().map(|part| part.table))
        .collect::<Vec<_>>();
    type Row = (i64, String, i64, String, String, i64, String, bool);
    let rows = sqlx::query_as::<_, Row>(
        "SELECT col.id, col.display_name, own.id, own.table_name, owner.name, link.linked_table_id, col.physical_name,
                EXISTS (SELECT 1 FROM table_storage_bindings binding WHERE binding.table_definition_id = own.id)
         FROM table_definition_links link JOIN table_definition_columns col ON col.id = link.column_id
         JOIN table_definitions own ON own.id = link.source_table_id JOIN schemas owner ON owner.id = own.schema_id
         WHERE link.linked_table_id = ANY($1) AND NOT own.deleted AND NOT own.is_global AND owner.name <> $2
           AND NOT EXISTS (SELECT 1 FROM table_definition_link_projections shown
                           WHERE shown.output_column_id = col.id AND NOT shown.overridable)
         ORDER BY owner.name, own.table_name, col.ordinal, col.id",
    )
    .bind(&targets)
    .bind(GLOBAL_SCHEMA_NAME)
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::database)?;
    let mut columns = Vec::with_capacity(rows.len());
    for (id, name, table, table_name, profile, target, physical, bound) in rows {
        // The parts of a document link each other.
        if received.iter().any(|received| received.writes(table)) {
            continue;
        }
        let relation = if bound {
            table_source::load(&mut *connection, table)
                .await?
                .read_sql()
        } else {
            qualified_table_name(&profile, &table_name)
        };
        columns.push(LinkColumn {
            id,
            name,
            table,
            table_name,
            profile,
            target,
            physical,
            relation,
        });
    }
    Ok(columns)
}

impl LinkColumn {
    /// Its links in live records as the column, the record, and the received
    /// table and row they point to.
    pub fn links_sql(&self) -> String {
        format!(
            "SELECT {}::BIGINT AS column_id, linked.id AS record_id, {}::BIGINT AS table_id, linked.{link} AS row_id
             FROM {} linked WHERE NOT linked.deleted AND linked.{link} IS NOT NULL",
            self.id,
            self.target,
            self.relation,
            link = quote(&self.physical),
        )
    }
}

/// A link that is there now.
#[derive(Clone, Copy, Debug, PartialEq, Eq, sqlx::FromRow)]
pub(super) struct Link {
    pub column_id: i64,
    pub record_id: i64,
    pub table_id: i64,
    pub row_id: i64,
}

/// The links to these rows of the received tables, in the order of the columns.
pub(super) async fn of_rows(
    connection: &mut PgConnection,
    columns: &[LinkColumn],
    rows: &[(i64, i64)],
) -> Result<Vec<Link>, Status> {
    if columns.is_empty() || rows.is_empty() {
        return Ok(Vec::new());
    }
    let mut query = QueryBuilder::<Postgres>::new("");
    for (place, column) in columns.iter().enumerate() {
        let wanted = rows
            .iter()
            .filter(|(table, _)| *table == column.target)
            .map(|(_, row)| *row);
        if place > 0 {
            query.push(" UNION ALL ");
        }
        query
            .push(format!(
                "({} AND linked.{} = ANY(",
                column.links_sql(),
                quote(&column.physical)
            ))
            .push_bind(wanted.collect::<Vec<_>>())
            .push(") ORDER BY linked.id)");
    }
    query
        .build_query_as()
        .fetch_all(connection)
        .await
        .map_err(crate::error::database)
}
