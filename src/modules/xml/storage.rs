//! Mappings in the database. Columns and tables are stored by identity, so a
//! rename never breaks a mapping; the API speaks their public names.

use std::collections::HashMap;
use std::collections::hash_map::Entry;

use common::proto::kompress::xml as api;
use sqlx::PgConnection;
use tonic::Status;

use super::invalid_mapping;
use super::mapping::{ColumnRef, Direction, Mapping, Node, Source, TableRef};
use super::path::{Name, Path, Step};
use super::template::Template;
use crate::catalog::repo::columns;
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
        let id: i64 = crate::catalog::repo::tables::id_in_schema(
            &mut *connection,
            self.schema_id,
            name.trim(),
        )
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
        let column = columns::by_id(&mut *connection, id)
            .await?
            .ok_or_else(|| crate::error::internal(sqlx::Error::RowNotFound))?;
        let info = self.table(connection, column.table_definition_id).await?;
        info.columns
            .values()
            .find(|column| column.id == id)
            .cloned()
            .ok_or_else(|| crate::error::internal("Mapped column vanished"))
    }
}

async fn load_table(connection: &mut PgConnection, id: i64) -> Result<TableInfo, Status> {
    let name: String = sqlx::query_scalar!("SELECT table_name FROM table_definitions WHERE id = $1", id)
        .fetch_one(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
    let stored = columns::by_table(&mut *connection, id).await?;
    let target_ids = stored
        .iter()
        .filter_map(|column| column.linked_table_id)
        .collect::<Vec<_>>();
    let targets = if target_ids.is_empty() {
        HashMap::new()
    } else {
        sqlx::query!(
            "SELECT id, table_name FROM table_definitions WHERE id = ANY($1)",
            target_ids.as_slice(),
        )
            .fetch_all(&mut *connection)
            .await
            .map_err(crate::error::internal)?
            .into_iter()
            .map(|row| (row.id, row.table_name))
            .collect::<HashMap<_, _>>()
    };
    let stored = stored.into_iter().map(|column| ColumnRef {
        id: column.id,
        table_id: id,
        physical: column.physical_name,
        name: column.display_name,
        links_to: column
            .linked_table_id
            .and_then(|id| targets.get(&id).cloned().map(|name| TableRef { id, name })),
    });
    let virtual_columns = sqlx::query!(
        r#"SELECT column_meta.id, column_meta.physical_name, column_meta.display_name,
                link.linked_table_id AS "linked_table_id?", target.table_name AS "linked_table_name?"
         FROM table_definition_columns column_meta
         LEFT JOIN table_definition_links link ON link.column_id = column_meta.id
         LEFT JOIN table_definitions target ON target.id = link.linked_table_id
         WHERE column_meta.table_definition_id = $1 AND column_meta.child_link_column_id IS NOT NULL
         ORDER BY column_meta.ordinal"#,
        id,
    )
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::internal)?
    .into_iter()
    .map(|row| ColumnRef {
        id: row.id,
        table_id: id,
        physical: row.physical_name,
        name: row.display_name,
        links_to: row
            .linked_table_id
            .zip(row.linked_table_name)
            .map(|(id, name)| TableRef { id, name }),
    });
    let mut names = ColumnNames::default();
    let mut columns = HashMap::new();
    for column in stored.chain(virtual_columns) {
        names.insert(&column.name, &column.physical)?;
        columns.insert(column.physical.clone(), column);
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
        let repeat = non_empty(&node.repeat_table);
        let source = if node.row_number {
            if column.is_some() || via.is_some() || value.is_some() || repeat.is_some() {
                return Err(crate::i18n::status_args(tonic::Code::InvalidArgument, "server-xml-row-number-exclusive",
                    &[("path", path.to_string())]));
            }
            Source::RowNumber
        } else if let Some(repeat) = repeat {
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
                via: None,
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
    let mut mapping = Mapping {
        name,
        table,
        root,
        namespaces,
        nodes,
    };
    resolve_routes(connection, &mut mapping).await?;
    let template = Template::compile(&mapping)?;
    Ok((mapping, template))
}

async fn resolve_routes(connection: &mut PgConnection, mapping: &mut Mapping) -> Result<(), Status> {
    let scopes: Vec<_> = mapping.nodes.iter().filter_map(|node| match &node.source {
        Source::Repeat { table, .. } => Some((node.path.elements.clone(), table.id)),
        _ => None,
    }).collect();
    for node in &mut mapping.nodes {
        let Source::Repeat { table, link, via } = &mut node.source else { continue };
        let path = &node.path.elements;
        let parent = scopes.iter()
            .filter(|(steps, _)| steps.len() < path.len() && path.starts_with(steps))
            .max_by_key(|(steps, _)| steps.len())
            .map_or(mapping.table.id, |(_, id)| *id);
        let route = crate::catalog::shared::collection_route::collection_route(connection, table.id, parent).await?;
        if route.link != link.physical {
            return Err(crate::i18n::status_args(tonic::Code::InvalidArgument, "server-collection-wrong-link",
                &[("column", link.name.clone())]));
        }
        *via = route.via;
    }
    Ok(())
}

pub(crate) async fn exists(
    connection: &mut PgConnection,
    schema_id: i64,
    name: &str,
) -> Result<bool, Status> {
    sqlx::query_scalar!(
        r#"SELECT EXISTS (SELECT 1 FROM xml_mappings WHERE schema_id = $1 AND lower(name) = lower($2)) AS "exists!""#,
        schema_id,
        name.trim(),
    )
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
    let existing: Option<i64> = sqlx::query_scalar!(
        "SELECT id FROM xml_mappings WHERE schema_id = $1 AND lower(name) = lower($2) FOR UPDATE",
        schema_id,
        &mapping.name,
    )
    .fetch_optional(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    let id: i64 = match existing {
        Some(id) => {
            sqlx::query!(
                "UPDATE xml_mappings
                 SET name = $2, table_id = $3, root_element = $4, namespaces = $5, updated_at = now()
                 WHERE id = $1",
                id,
                &mapping.name,
                mapping.table.id,
                mapping.root.to_string(),
                &namespaces,
            )
            .execute(&mut *connection)
            .await
            .map_err(crate::error::internal)?;
            sqlx::query!("DELETE FROM xml_mapping_nodes WHERE mapping_id = $1", id)
                .execute(&mut *connection)
                .await
                .map_err(crate::error::internal)?;
            id
        }
        None => sqlx::query_scalar!(
            "INSERT INTO xml_mappings (schema_id, name, table_id, root_element, namespaces)
             VALUES ($1, $2, $3, $4, $5) RETURNING id",
            schema_id,
            &mapping.name,
            mapping.table.id,
            mapping.root.to_string(),
            &namespaces,
        )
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
            Source::RowNumber => (None, None, None, None),
            Source::Repeat { table, link, .. } => (Some(link.id), None, Some(table.id), None),
        };
        sqlx::query!(
            "INSERT INTO xml_mapping_nodes
                (mapping_id, ordinal, path, column_id, via_column_id, repeat_table_id, value, row_number, direction)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
            id,
            ordinal as i32,
            node.path.to_string(),
            column,
            via,
            repeat,
            value,
            matches!(node.source, Source::RowNumber),
            node.direction as _,
        )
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
    let row = sqlx::query!(
        "SELECT id, name, table_id, root_element, namespaces FROM xml_mappings
         WHERE schema_id = $1 AND lower(name) = lower($2)",
        catalog.schema_id,
        name.trim(),
    )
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
    let id: i64 = row.id;
    let table_id: i64 = row.table_id;
    let root: String = row.root_element;
    let namespaces = row.namespaces;
    let nodes = sqlx::query!(
        r#"SELECT path, column_id, via_column_id, repeat_table_id, value, row_number, direction AS "direction: Direction"
         FROM xml_mapping_nodes WHERE mapping_id = $1 ORDER BY ordinal"#,
        id,
    )
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    let table = catalog.table(connection, table_id).await?.table.clone();
    let mut mapping = Mapping {
        name: row.name,
        table,
        root: Name::parse(&root).map_err(crate::error::internal)?,
        namespaces: serde_json::from_value(namespaces).map_err(crate::error::internal)?,
        nodes: Vec::with_capacity(nodes.len()),
    };
    for node in nodes {
        let path: String = node.path;
        let column: Option<i64> = node.column_id;
        let via: Option<i64> = node.via_column_id;
        let repeat: Option<i64> = node.repeat_table_id;
        let value: Option<String> = node.value;
        let direction: Direction = node.direction;
        let source = match (column, via, repeat, node.row_number) {
            (Some(link), None, Some(table), false) => Source::Repeat {
                via: None,
                table: catalog.table(connection, table).await?.table.clone(),
                link: catalog.column_by_id(connection, link).await?,
            },
            (Some(column), Some(via), None, false) => Source::Linked {
                via: catalog.column_by_id(connection, via).await?,
                column: catalog.column_by_id(connection, column).await?,
                default: value,
            },
            (Some(column), None, None, false) => Source::Column {
                column: catalog.column_by_id(connection, column).await?,
                default: value,
            },
            (None, None, None, false) => Source::Constant(value.unwrap_or_default()),
            (None, None, None, true) if value.is_none() => Source::RowNumber,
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
    resolve_routes(connection, &mut mapping).await?;
    let template = Template::compile(&mapping)?;
    Ok((mapping, template))
}

pub(crate) async fn list(
    connection: &mut PgConnection,
    schema_id: i64,
) -> Result<Vec<api::XmlMappingSummary>, Status> {
    let rows = sqlx::query!(
        r#"SELECT mapping.name, definition.table_name, mapping.root_element
         FROM xml_mappings mapping
         JOIN table_definitions definition ON definition.id = mapping.table_id
         WHERE definition.deleted = FALSE AND mapping.schema_id = $1 ORDER BY lower(mapping.name)"#,
        schema_id,
    )
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    Ok(rows.into_iter()
        .map(|row| api::XmlMappingSummary {
            name: row.name,
            table_name: row.table_name,
            root_element: row.root_element,
        })
        .collect())
}

pub(crate) async fn delete(
    connection: &mut PgConnection,
    schema_id: i64,
    name: &str,
) -> Result<(), Status> {
    let deleted =
        sqlx::query!("DELETE FROM xml_mappings WHERE schema_id = $1 AND lower(name) = lower($2)", schema_id, name.trim())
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
