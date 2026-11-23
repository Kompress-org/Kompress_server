use std::collections::{HashMap, HashSet};

use common::alias::canonical_alias;
use common::proto::komp_ac::table_definition::{
    ColumnDefinition, EmptyTableDefinition, empty_table_column::Column,
};
use sqlx::{FromRow, Postgres, Transaction};
use tonic::Status;

#[derive(FromRow)]
struct CatalogColumn {
    id: i64,
    physical_name: String,
    display_name: String,
    generated_from_physical_column: Option<String>,
}

pub(super) struct ReplacementPlan {
    pub removed_column_ids: Vec<i64>,
    order: Vec<Column>,
}

pub(super) fn new_columns(
    definition: &EmptyTableDefinition,
) -> Result<Vec<ColumnDefinition>, Status> {
    definition
        .columns
        .iter()
        .filter_map(|entry| match &entry.column {
            Some(Column::NewColumn(column)) => Some(Ok(column.clone())),
            Some(Column::ExistingColumnId(id)) if *id > 0 => None,
            _ => Some(Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-551d0b4c1288",
            ))),
        })
        .collect()
}

async fn columns(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
) -> Result<Vec<CatalogColumn>, Status> {
    sqlx::query_as::<_, CatalogColumn>(
        r#"SELECT column_meta.id, column_meta.physical_name, column_meta.display_name,
                  column_meta.generated_from_physical_column
           FROM table_definition_columns column_meta
           WHERE column_meta.table_definition_id = $1 AND column_meta.child_link_column_id IS NULL
           ORDER BY column_meta.ordinal"#,
    )
    .bind(table_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)
}

fn append_group<'a>(
    root: &'a CatalogColumn,
    columns: &'a [CatalogColumn],
    selected: &mut HashSet<i64>,
    ordered: &mut Vec<&'a CatalogColumn>,
) -> Result<(), Status> {
    if !selected.insert(root.id) {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-c2920dfad6f2",
            &[("v0", format!("{}", root.display_name))],
        ));
    }
    ordered.push(root);
    for child in columns.iter().filter(|column| {
        column.generated_from_physical_column.as_deref() == Some(root.physical_name.as_str())
    }) {
        append_group(child, columns, selected, ordered)?;
    }
    Ok(())
}

pub(super) async fn prepare(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    definition: EmptyTableDefinition,
) -> Result<ReplacementPlan, Status> {
    let columns = columns(tx, table_id).await?;
    let mut retained = HashSet::new();
    let mut order = Vec::new();
    let mut ordered = Vec::new();
    for entry in definition.columns {
        let entry = entry.column.ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-fa79de43694d")
        })?;
        if let Column::ExistingColumnId(id) = &entry {
            let column = columns
                .iter()
                .find(|column| column.id == *id)
                .ok_or_else(|| {
                    crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-04954e93567a",
                        &[("v0", format!("{}", id))],
                    )
                })?;
            if column.generated_from_physical_column.is_some() {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-1947971e5a41",
                    &[("v0", format!("{}", column.display_name))],
                ));
            }
            append_group(column, &columns, &mut retained, &mut ordered)?;
        }
        order.push(entry);
    }
    Ok(ReplacementPlan {
        removed_column_ids: columns
            .iter()
            .filter(|column| !retained.contains(&column.id))
            .map(|column| column.id)
            .collect(),
        order,
    })
}

pub(super) async fn apply_order(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    plan: ReplacementPlan,
) -> Result<(), Status> {
    let columns = columns(tx, table_id).await?;
    let mut selected = HashSet::new();
    let mut ordered = Vec::new();
    for entry in plan.order {
        let column = match entry {
            Column::ExistingColumnId(id) => columns.iter().find(|column| column.id == id),
            Column::NewColumn(definition) => {
                let alias = canonical_alias(&definition.name);
                columns
                    .iter()
                    .find(|column| canonical_alias(&column.display_name) == alias)
            }
        }
        .ok_or_else(|| crate::error::internal("Replacement column was not saved"))?;
        append_group(column, &columns, &mut selected, &mut ordered)?;
    }
    if selected.len() != columns.len() {
        return Err(crate::error::internal(
            "Replacement order does not cover every stored column",
        ));
    }
    let stored = sqlx::query_scalar::<_, serde_json::Value>(
        "SELECT columns FROM active_table_definitions WHERE id = $1",
    )
    .bind(table_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let definitions: Vec<crate::table_definition::models::ColumnDeclaration> =
        serde_json::from_value(stored).map_err(crate::error::internal)?;
    let mut by_alias = definitions
        .into_iter()
        .map(|column| (column.name.clone(), column))
        .collect::<HashMap<_, _>>();
    let mut definitions = Vec::new();
    sqlx::query(
        "UPDATE table_definition_columns SET ordinal = -ordinal WHERE table_definition_id = $1",
    )
    .bind(table_id)
    .execute(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    for (index, column) in ordered.iter().enumerate() {
        definitions.push(
            by_alias
                .remove(&column.display_name)
                .ok_or_else(|| crate::error::internal("Stored column definition is missing"))?,
        );
        let ordinal = i32::try_from(index + 1).map_err(|_| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-f0cf4e4433c2")
        })?;
        sqlx::query("UPDATE table_definition_columns SET ordinal = $1 WHERE id = $2")
            .bind(ordinal)
            .bind(column.id)
            .execute(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
    }
    crate::table_definition::child_references::place_staged_after_columns(tx, table_id).await?;
    if !by_alias.is_empty() {
        return Err(crate::error::internal(
            "Stored definition contains unexpected columns",
        ));
    }
    sqlx::query("UPDATE table_definitions SET columns = $1 WHERE id = $2")
        .bind(serde_json::to_value(definitions).map_err(crate::error::internal)?)
        .bind(table_id)
        .execute(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    crate::table_definition::recipe::record_reordered(tx, table_id).await?;
    Ok(())
}
