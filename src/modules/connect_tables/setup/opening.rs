use super::{api, invalid, problem, require};
use crate::{catalog::repo::columns, error::database};
use common::alias::canonical_table_name;
use sqlx::PgConnection;
use std::collections::HashMap;
use tonic::Status;

pub(in crate::modules::connect_tables) async fn previous_columns(
    db: &mut PgConnection,
    schema: i64,
    role: &str,
    definition: &api::Connection,
) -> Result<(i64, HashMap<i64, i64>), Status> {
    let card = require(&definition.source)?;
    let o = require(&definition.opening)?;
    let missing = |name: &str| problem("server-connect-opening-missing", name);
    // The same opening in both years keeps its source ID through table renames.
    let table: i64 = sqlx::query_scalar(
        "SELECT t.id FROM active_table_definitions t
         LEFT JOIN table_connections c ON c.schema_id = t.schema_id
           AND lower(c.name) = lower($2) AND c.definition->>'opening' IS NOT NULL
         WHERE t.schema_id = $1 AND NOT t.is_global
           AND (t.id = c.source_id OR (c.source_id IS NULL AND t.canonical_table_name = $3))",
    )
    .bind(schema).bind(&definition.name).bind(canonical_table_name(&card.name))
    .fetch_optional(&mut *db).await.map_err(database)?.ok_or_else(|| missing(&card.name))?;
    crate::auth::rbac::authorize_catalogue_read_on(db, role, table).await?;
    let fields = columns::by_tables(&mut *db, &[card.id, table]).await?;
    let mut columns = HashMap::new();
    for c in [
        require(&o.number)?,
        require(&o.goods)?,
        require(&o.batch)?,
        require(&o.quantity)?,
        require(&o.cost)?,
    ]
    .into_iter()
    .chain(&o.copy)
    {
        let to = fields.iter().find(|field| field.id == c.id).ok_or_else(invalid)?;
        let from = fields.iter()
            .find(|field| field.table_definition_id == table && field.physical_name == to.physical_name)
            .ok_or_else(|| missing(&c.name))?;
        if from.field_type != to.field_type
            || from.currency != to.currency
            || from.linked_table_id != to.linked_table_id
        {
            return Err(problem("server-connect-type", &c.name));
        }
        columns.insert(c.id, from.id);
    }
    Ok((table, columns))
}
