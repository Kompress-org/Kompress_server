use super::{Cell, PhysicalRow, Postgres, Status, Transaction, WriteSchema, internal, table_source};
use sqlx::{PgConnection, Row};

pub(super) struct Condition {
    link: String,
    own: String,
    linked: String,
    target: i64,
}

pub(super) async fn load(db: &mut PgConnection, table_id: i64) -> Result<Vec<Condition>, Status> {
    sqlx::query_as!(
        Condition,
        "SELECT link.physical_name AS link, own.physical_name AS own,
                linked.physical_name AS linked, linked.table_definition_id AS target
         FROM table_definition_link_conditions c
         JOIN table_definition_columns link ON link.id = c.link_column_id
         JOIN table_definition_columns own ON own.id = c.own_column_id
         JOIN table_definition_columns linked ON linked.id = c.linked_column_id
         WHERE link.table_definition_id = $1 ORDER BY link.ordinal, linked.ordinal",
        table_id,
    )
    .fetch_all(db)
    .await
    .map_err(internal)
}

pub(super) async fn validate(
    tx: &mut Transaction<'_, Postgres>,
    schema: &WriteSchema,
    values: &PhysicalRow<Cell>,
    previous: Option<&PhysicalRow<Cell>>,
) -> Result<(), Status> {
    let value = |key: &str| values.get(key).and_then(Cell::link_id);
    let changed = |key: &str| previous.is_none_or(|old| old.get(key).and_then(Cell::link_id) != value(key));
    for group in schema.conditions.chunk_by(|a, b| a.link == b.link) {
        let link = &group[0];
        let Some(id) = value(&link.link) else { continue };
        let selected = changed(&link.link);
        let checks = group.iter()
            .filter(|c| selected || changed(&c.own))
            .filter_map(|c| Some((c, value(&c.own)?)))
            .collect::<Vec<_>>();
        if checks.is_empty() { continue; }

        // The picker offers current rows, even when the link copies other values.
        let source = table_source::load(&mut **tx, link.target).await?;
        let fields = checks.iter().map(|(c, _)| table_source::quote(&c.linked)).collect::<Vec<_>>().join(", ");
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {fields} FROM {} WHERE id = $1 AND {} FOR SHARE",
            source.physical_relation(), source.scope_predicate()
        ))).bind(id).fetch_optional(&mut **tx).await.map_err(internal)?;
        for (index, (condition, own)) in checks.into_iter().enumerate() {
            if let Some(row) = &row && row.try_get::<Option<i64>, _>(index).map_err(internal)? == Some(own) {
                continue;
            }
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition, "server-link-condition-mismatch",
                &[("v0", schema.names.alias(&link.link)?.to_owned()), ("v1", schema.names.alias(&condition.own)?.to_owned())],
            ));
        }
    }
    Ok(())
}
