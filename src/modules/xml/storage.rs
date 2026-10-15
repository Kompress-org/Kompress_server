//! Mappings in the database. Columns and tables are stored by identity, so a
//! rename never breaks a mapping; the API speaks their public names.

use std::collections::HashMap;
use std::collections::hash_map::Entry;

use common::proto::komp_ac::xml as api;
use sqlx::{PgConnection, Row};
use tonic::Status;

use super::invalid_mapping;
use super::mapping::{ColumnRef, Direction, Mapping, Node, Source, TableRef};
use super::path::{Name, Path, Step};
use super::template::Template;
use crate::catalog::shared::row_data::ColumnNames;

pub(crate) struct TableInfo {
    pub table: TableRef,
    pub names: ColumnNames,
    pub columns: HashMap<String, ColumnRef>,
}

impl TableInfo {
    fn column(&self, alias: &str) -> Result<ColumnRef, Status> {
        let physical = self.names.physical(alias).map_err(|_| {
            invalid_mapping(format!(
                "table '{}' has no column '{alias}'",
                self.table.name
            ))
        })?;
        Ok(self.columns[physical].clone())
    }
}

/// Catalog lookups for one profile, cached for the length of a request.
pub(crate) struct Catalog {
    pub schema_id: i64,
    tables: HashMap<i64, TableInfo>,
}

impl Catalog {
    pub(crate) fn new(schema_id: i64) -> Self {
        Self {
            schema_id,
            tables: HashMap::new(),
        }
    }

    pub(crate) async fn table_by_name(
        &mut self,
        connection: &mut PgConnection,
        name: &str,
    ) -> Result<&TableInfo, Status> {
        let id: i64 = sqlx::query_scalar(
            "SELECT id FROM table_definitions
             WHERE schema_id = $1 AND canonical_table_name = lower($2) AND deleted = FALSE",
        )
        .bind(self.schema_id)
        .bind(name.trim())
        .fetch_optional(&mut *connection)
        .await
        .map_err(crate::error::internal)?
        .ok_or_else(|| invalid_mapping(format!("table '{name}' does not exist")))?;
        self.table(connection, id).await
    }

    pub(crate) async fn table(
        &mut self,
        connection: &mut PgConnection,
        id: i64,
    ) -> Result<&TableInfo, Status> {
        Ok(match self.tables.entry(id) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => entry.insert(load_table(connection, id).await?),
        })
    }

    async fn column_by_id(
        &mut self,
        connection: &mut PgConnection,
        id: i64,
    ) -> Result<ColumnRef, Status> {
        let table_id: i64 = sqlx::query_scalar(
            "SELECT table_definition_id FROM table_definition_columns WHERE id = $1",
        )
        .bind(id)
        .fetch_one(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
        let info = self.table(connection, table_id).await?;
        info.columns
            .values()
            .find(|column| column.id == id)
            .cloned()
            .ok_or_else(|| crate::error::internal("Mapped column vanished"))
    }
}

async fn load_table(connection: &mut PgConnection, id: i64) -> Result<TableInfo, Status> {
    let name: String = sqlx::query_scalar("SELECT table_name FROM table_definitions WHERE id = $1")
        .bind(id)
        .fetch_one(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
    let rows = sqlx::query(
        "SELECT column_meta.id, column_meta.physical_name, column_meta.display_name,
                link.linked_table_id, target.table_name AS linked_table_name
         FROM table_definition_columns column_meta
         LEFT JOIN table_definition_links link ON link.column_id = column_meta.id
         LEFT JOIN table_definitions target ON target.id = link.linked_table_id
         WHERE column_meta.table_definition_id = $1
         ORDER BY column_meta.ordinal",
    )
    .bind(id)
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    let mut names = ColumnNames::default();
    let mut columns = HashMap::new();
    for row in rows {
        let physical: String = row
            .try_get("physical_name")
            .map_err(crate::error::internal)?;
        let alias: String = row
            .try_get("display_name")
            .map_err(crate::error::internal)?;
        let linked: Option<i64> = row
            .try_get("linked_table_id")
            .map_err(crate::error::internal)?;
        let linked_name: Option<String> = row
            .try_get("linked_table_name")
            .map_err(crate::error::internal)?;
        names.insert(&alias, &physical)?;
        columns.insert(
            physical.clone(),
            ColumnRef {
                id: row.try_get("id").map_err(crate::error::internal)?,
                table_id: id,
                physical,
                name: alias,
                links_to: linked
                    .zip(linked_name)
                    .map(|(id, name)| TableRef { id, name }),
            },
        );
    }
    Ok(TableInfo {
        table: TableRef { id, name },
        names,
        columns,
    })
}

fn non_empty(value: &str) -> Option<String> {
    let value = value.trim();
    (!value.is_empty()).then(|| value.to_string())
}

/// Resolves a mapping as the API describes it and checks it compiles.
pub(crate) async fn resolve(
    connection: &mut PgConnection,
    catalog: &mut Catalog,
    proto: &api::XmlMapping,
) -> Result<(Mapping, Template), Status> {
    let name = non_empty(&proto.name).ok_or_else(|| invalid_mapping("the mapping has no name"))?;
    let table = catalog
        .table_by_name(connection, &proto.table_name)
        .await?
        .table
        .clone();
    let root = Name::parse(proto.root_element.trim()).map_err(invalid_mapping)?;
    let namespaces = proto
        .namespaces
        .iter()
        .map(|namespace| {
            (
                namespace.prefix.trim().to_string(),
                namespace.uri.trim().to_string(),
            )
        })
        .collect::<Vec<_>>();

    let paths = proto
        .nodes
        .iter()
        .map(|node| Path::parse(&node.path).map_err(invalid_mapping))
        .collect::<Result<Vec<_>, _>>()?;
    let mut repeat_tables: Vec<(Vec<Step>, i64)> = Vec::new();
    for (node, path) in proto.nodes.iter().zip(&paths) {
        if let Some(repeat) = non_empty(&node.repeat_table) {
            let id = catalog.table_by_name(connection, &repeat).await?.table.id;
            repeat_tables.push((path.elements.clone(), id));
        }
    }
    // A node reads from the table of the innermost repeat at or above it.
    let scope_table = |elements: &[Step]| {
        repeat_tables
            .iter()
            .filter(|(steps, _)| elements.starts_with(steps))
            .max_by_key(|(steps, _)| steps.len())
            .map_or(table.id, |(_, id)| *id)
    };

    let mut nodes = Vec::with_capacity(proto.nodes.len());
    for (node, path) in proto.nodes.iter().zip(paths) {
        let direction = Direction::from_proto(node.direction)?;
        let column = non_empty(&node.column);
        let via = non_empty(&node.via_column);
        let value = non_empty(&node.value);
        let source = if let Some(repeat) = non_empty(&node.repeat_table) {
            if via.is_some() || value.is_some() {
                return Err(invalid_mapping(format!(
                    "'{path}': a repeat takes only a table and its link column"
                )));
            }
            let link = column.ok_or_else(|| {
                invalid_mapping(format!("'{path}': a repeat needs its link column"))
            })?;
            let info = catalog.table_by_name(connection, &repeat).await?;
            Source::Repeat {
                table: info.table.clone(),
                link: info.column(&link)?,
            }
        } else if let Some(via) = via {
            let column = column.ok_or_else(|| {
                invalid_mapping(format!("'{path}': a linked value needs its column"))
            })?;
            let scope = scope_table(&path.elements);
            let via = catalog.table(connection, scope).await?.column(&via)?;
            let target = via.links_to.clone().ok_or_else(|| {
                invalid_mapping(format!("'{path}': column '{}' is not a link", via.name))
            })?;
            let column = catalog
                .table(connection, target.id)
                .await?
                .column(&column)?;
            Source::Linked {
                via,
                column,
                default: value,
            }
        } else if let Some(column) = column {
            let scope = scope_table(&path.elements);
            Source::Column {
                column: catalog.table(connection, scope).await?.column(&column)?,
                default: value,
            }
        } else if let Some(value) = value {
            Source::Constant(value)
        } else {
            return Err(invalid_mapping(format!(
                "'{path}' has neither a column nor a value"
            )));
        };
        nodes.push(Node {
            path,
            source,
            direction,
        });
    }
    let mapping = Mapping {
        name,
        table,
        root,
        namespaces,
        nodes,
    };
    let template = Template::compile(&mapping)?;
    Ok((mapping, template))
}

pub(crate) async fn exists(
    connection: &mut PgConnection,
    schema_id: i64,
    name: &str,
) -> Result<bool, Status> {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM xml_mappings WHERE schema_id = $1 AND lower(name) = lower($2))",
    )
    .bind(schema_id)
    .bind(name.trim())
    .fetch_one(connection)
    .await
    .map_err(crate::error::internal)
}

pub(crate) async fn save(
    connection: &mut PgConnection,
    schema_id: i64,
    mapping: &Mapping,
) -> Result<(), Status> {
    let namespaces = serde_json::to_value(&mapping.namespaces).map_err(crate::error::internal)?;
    let existing: Option<i64> = sqlx::query_scalar(
        "SELECT id FROM xml_mappings WHERE schema_id = $1 AND lower(name) = lower($2) FOR UPDATE",
    )
    .bind(schema_id)
    .bind(&mapping.name)
    .fetch_optional(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    let id: i64 = match existing {
        Some(id) => {
            sqlx::query(
                "UPDATE xml_mappings
                 SET name = $2, table_id = $3, root_element = $4, namespaces = $5, updated_at = now()
                 WHERE id = $1",
            )
            .bind(id)
            .bind(&mapping.name)
            .bind(mapping.table.id)
            .bind(mapping.root.to_string())
            .bind(&namespaces)
            .execute(&mut *connection)
            .await
            .map_err(crate::error::internal)?;
            sqlx::query("DELETE FROM xml_mapping_nodes WHERE mapping_id = $1")
                .bind(id)
                .execute(&mut *connection)
                .await
                .map_err(crate::error::internal)?;
            id
        }
        None => sqlx::query_scalar(
            "INSERT INTO xml_mappings (schema_id, name, table_id, root_element, namespaces)
             VALUES ($1, $2, $3, $4, $5) RETURNING id",
        )
        .bind(schema_id)
        .bind(&mapping.name)
        .bind(mapping.table.id)
        .bind(mapping.root.to_string())
        .bind(&namespaces)
        .fetch_one(&mut *connection)
        .await
        .map_err(crate::error::internal)?,
    };
    for (ordinal, node) in mapping.nodes.iter().enumerate() {
        let (column, via, repeat, value) = match &node.source {
            Source::Column { column, default } => (Some(column.id), None, None, default.clone()),
            Source::Linked {
                via,
                column,
                default,
            } => (Some(column.id), Some(via.id), None, default.clone()),
            Source::Constant(value) => (None, None, None, Some(value.clone())),
            Source::Repeat { table, link } => (Some(link.id), None, Some(table.id), None),
        };
        sqlx::query(
            "INSERT INTO xml_mapping_nodes
                (mapping_id, ordinal, path, column_id, via_column_id, repeat_table_id, value, direction)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
        )
        .bind(id)
        .bind(ordinal as i32)
        .bind(node.path.to_string())
        .bind(column)
        .bind(via)
        .bind(repeat)
        .bind(value)
        .bind(node.direction)
        .execute(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
    }
    Ok(())
}

pub(crate) async fn load(
    connection: &mut PgConnection,
    catalog: &mut Catalog,
    name: &str,
) -> Result<(Mapping, Template), Status> {
    let row = sqlx::query(
        "SELECT id, name, table_id, root_element, namespaces FROM xml_mappings
         WHERE schema_id = $1 AND lower(name) = lower($2)",
    )
    .bind(catalog.schema_id)
    .bind(name.trim())
    .fetch_optional(&mut *connection)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::NotFound,
            "server-template-c84d1f7a2b63",
            &[("v0", name.to_string())],
        )
    })?;
    let id: i64 = row.try_get("id").map_err(crate::error::internal)?;
    let table_id: i64 = row.try_get("table_id").map_err(crate::error::internal)?;
    let root: String = row
        .try_get("root_element")
        .map_err(crate::error::internal)?;
    let namespaces: serde_json::Value =
        row.try_get("namespaces").map_err(crate::error::internal)?;
    let nodes = sqlx::query(
        "SELECT path, column_id, via_column_id, repeat_table_id, value, direction
         FROM xml_mapping_nodes WHERE mapping_id = $1 ORDER BY ordinal",
    )
    .bind(id)
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    let table = catalog.table(connection, table_id).await?.table.clone();
    let mut mapping = Mapping {
        name: row.try_get("name").map_err(crate::error::internal)?,
        table,
        root: Name::parse(&root).map_err(crate::error::internal)?,
        namespaces: serde_json::from_value(namespaces).map_err(crate::error::internal)?,
        nodes: Vec::with_capacity(nodes.len()),
    };
    for node in nodes {
        let path: String = node.try_get("path").map_err(crate::error::internal)?;
        let column: Option<i64> = node.try_get("column_id").map_err(crate::error::internal)?;
        let via: Option<i64> = node
            .try_get("via_column_id")
            .map_err(crate::error::internal)?;
        let repeat: Option<i64> = node
            .try_get("repeat_table_id")
            .map_err(crate::error::internal)?;
        let value: Option<String> = node.try_get("value").map_err(crate::error::internal)?;
        let direction: Direction = node.try_get("direction").map_err(crate::error::internal)?;
        let source = match (column, via, repeat) {
            (Some(link), None, Some(table)) => Source::Repeat {
                table: catalog.table(connection, table).await?.table.clone(),
                link: catalog.column_by_id(connection, link).await?,
            },
            (Some(column), Some(via), None) => Source::Linked {
                via: catalog.column_by_id(connection, via).await?,
                column: catalog.column_by_id(connection, column).await?,
                default: value,
            },
            (Some(column), None, None) => Source::Column {
                column: catalog.column_by_id(connection, column).await?,
                default: value,
            },
            (None, None, None) => Source::Constant(value.unwrap_or_default()),
            _ => {
                return Err(crate::error::internal(
                    "Stored XML mapping node is inconsistent",
                ));
            }
        };
        mapping.nodes.push(Node {
            path: Path::parse(&path).map_err(crate::error::internal)?,
            source,
            direction,
        });
    }
    let template = Template::compile(&mapping)?;
    Ok((mapping, template))
}

pub(crate) async fn list(
    connection: &mut PgConnection,
    schema_id: i64,
) -> Result<Vec<api::XmlMappingSummary>, Status> {
    let rows = sqlx::query(
        "SELECT mapping.name, definition.table_name, mapping.root_element
         FROM xml_mappings mapping
         JOIN table_definitions definition ON definition.id = mapping.table_id
         WHERE mapping.schema_id = $1 ORDER BY lower(mapping.name)",
    )
    .bind(schema_id)
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    rows.into_iter()
        .map(|row| {
            Ok(api::XmlMappingSummary {
                name: row.try_get("name").map_err(crate::error::internal)?,
                table_name: row.try_get("table_name").map_err(crate::error::internal)?,
                root_element: row
                    .try_get("root_element")
                    .map_err(crate::error::internal)?,
            })
        })
        .collect()
}

pub(crate) async fn delete(
    connection: &mut PgConnection,
    schema_id: i64,
    name: &str,
) -> Result<(), Status> {
    let deleted =
        sqlx::query("DELETE FROM xml_mappings WHERE schema_id = $1 AND lower(name) = lower($2)")
            .bind(schema_id)
            .bind(name.trim())
            .execute(&mut *connection)
            .await
            .map_err(|error| match &error {
                // Another module (a document exchange channel) still uses it.
                sqlx::Error::Database(database) if database.is_foreign_key_violation() => {
                    crate::i18n::status(tonic::Code::FailedPrecondition, "server-9c4e1a7d3b82")
                }
                _ => crate::error::internal(error),
            })?;
    if deleted.rows_affected() == 0 {
        return Err(crate::i18n::status_args(
            tonic::Code::NotFound,
            "server-template-c84d1f7a2b63",
            &[("v0", name.to_string())],
        ));
    }
    Ok(())
}
