use common::alias::canonical_alias;
use common::proto::kompress::table_definition::ColumnDefinition;
use sqlx::{Postgres, Transaction};
use tonic::{Code, Status};

pub(super) async fn register(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    table: &str,
    columns: &[ColumnDefinition],
) -> Result<(), Status> {
    for column in columns {
        let mut seen = std::collections::HashSet::new();
        for condition in &column.link_conditions {
            let invalid = || {
                crate::i18n::status_args(
                    Code::InvalidArgument,
                    "server-link-condition-definition",
                    &[
                        ("v0", table.to_owned()),
                        ("v1", column.name.clone()),
                        ("v2", condition.linked_column.clone()),
                        ("v3", condition.own_column.clone()),
                    ],
                )
            };
            let own = canonical_alias(&condition.own_column);
            let linked = canonical_alias(&condition.linked_column);
            if column.linked_value.is_some() || !seen.insert(linked.clone()) {
                return Err(invalid());
            }
            let pair = sqlx::query!(
                "SELECT link.id, linked.id AS linked_id, own.id AS own_id, target.linked_table_id,
                        destination.linked_table_id AS linked_target, origin.linked_table_id AS own_target
                 FROM table_definition_columns link
                 JOIN table_definition_links target ON target.column_id = link.id
                 JOIN table_definition_columns own ON own.table_definition_id = link.table_definition_id
                 JOIN table_definition_links origin ON origin.column_id = own.id
                 JOIN table_definition_columns linked ON linked.table_definition_id = target.linked_table_id
                 JOIN table_definition_links destination ON destination.column_id = linked.id
                 WHERE link.table_definition_id = $1 AND link.canonical_display_name = $2
                   AND own.canonical_display_name = $3 AND linked.canonical_display_name = $4
                   AND NOT EXISTS (SELECT 1 FROM table_definition_link_projections WHERE output_column_id IN (link.id, own.id, linked.id))",
                table_id, canonical_alias(&column.name), &own, &linked,
            ).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?.ok_or_else(invalid)?;
            // Projections added in the same request are not yet in the catalog.
            let projected = |name: &str| columns.iter().any(|c| c.linked_value.is_some() && canonical_alias(&c.name) == name);
            if pair.id == pair.own_id || pair.linked_target != pair.own_target
                || projected(&own) || (pair.linked_table_id == table_id && projected(&linked)) {
                return Err(invalid());
            }
            sqlx::query!(
                "INSERT INTO table_definition_link_conditions (link_column_id, linked_column_id, own_column_id)
                 VALUES ($1, $2, $3)", pair.id, pair.linked_id, pair.own_id,
            ).execute(&mut **tx).await.map_err(crate::error::internal)?;
        }
    }
    Ok(())
}

pub(super) async fn remove(tx: &mut Transaction<'_, Postgres>, ids: &[i64]) -> Result<(), Status> {
    if let Some(used) = sqlx::query!(
        "SELECT t.table_name, link.display_name, used.display_name AS used_name
         FROM table_definition_link_conditions c
         JOIN table_definition_columns link ON link.id = c.link_column_id
         JOIN table_definitions t ON t.id = link.table_definition_id
         JOIN table_definition_columns used ON used.id IN (c.linked_column_id, c.own_column_id)
         WHERE used.id = ANY($1) AND NOT (link.id = ANY($1)) LIMIT 1",
        ids,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::error::internal)?
    {
        return Err(crate::i18n::status_args(
            Code::FailedPrecondition,
            "server-link-condition-used",
            &[
                ("v0", used.used_name),
                ("v1", used.table_name),
                ("v2", used.display_name),
            ],
        ));
    }
    sqlx::query!(
        "DELETE FROM table_definition_link_conditions WHERE link_column_id = ANY($1)",
        ids
    )
    .execute(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    Ok(())
}

/// A copy or import can resolve both sides only after all tables have their links.
pub(super) async fn restore(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    table: &str,
    columns: &[common::blueprint::ColumnDeclaration],
) -> Result<(), Status> {
    let links = columns.iter().filter(|column| !column.link_conditions.is_empty())
        .map(|column| column.to_definition()).collect::<Vec<_>>();
    register(tx, table_id, table, &links).await
}
