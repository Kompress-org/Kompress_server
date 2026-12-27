use super::{
    api,
    catalog::{Catalog, Mode},
    invalid, problem, require,
};
use sqlx::PgConnection;
use std::collections::HashMap;
use tonic::Status;

// Only the card table needs to exist in the predecessor. Bind by the
// blueprint names there, then use column IDs for the rest of the review.
pub(in crate::modules::connect_tables) async fn previous_columns(
    db: &mut PgConnection,
    schema: i64,
    role: &str,
    card: &api::Table,
    o: &api::OpeningMapping,
) -> Result<(i64, HashMap<i64, i64>), Status> {
    let mut previous = api::Connection {
        source: Some(api::Table {
            name: card.name.clone(),
            ..Default::default()
        }),
        ..Default::default()
    };
    let old = Catalog::resolve(db, schema, &mut previous, Mode::Existing).await?;
    let table = require(&previous.source)?.id;
    crate::auth::rbac::authorize_catalogue_read_on(db, role, table).await?;
    let current = crate::catalog::repo::columns::by_tables(&mut *db, &[card.id]).await?;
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
        let from = old.by_name(table, &c.name)?;
        let to = current
            .iter()
            .find(|field| field.id == c.id)
            .ok_or_else(invalid)?;
        for target in [from.linked_table_id, to.linked_table_id]
            .into_iter()
            .flatten()
        {
            let (name, shared): (String, bool) = sqlx::query_as(
                "SELECT table_name, is_global FROM active_table_definitions WHERE id = $1",
            )
            .bind(target)
            .fetch_one(&mut *db)
            .await
            .map_err(crate::error::database)?;
            if !shared {
                return Err(problem("server-connect-opening-local", &name));
            }
        }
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
