use common::alias::canonical_alias;
use prost_types::{Value, value::Kind};
use sqlx::{PgPool, Row};
use std::collections::HashMap;
use tonic::Status;

/// Resolves configured user-facing option aliases to stable stored values.
/// Canonical values remain valid input and always win before alias lookup.
pub(crate) async fn resolve_option_alias_inputs(
    db_pool: &PgPool,
    table_definition_id: i64,
    data: &mut HashMap<String, Value>,
) -> Result<(), Status> {
    let rows = sqlx::query(
        r#"SELECT column_definition.display_name, alias.canonical_value,
                  alias.canonical_display_alias
           FROM column_option_value_aliases alias
           JOIN table_definition_columns column_definition ON column_definition.id = alias.column_id
           WHERE column_definition.table_definition_id = $1"#,
    )
    .bind(table_definition_id)
    .fetch_all(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load option aliases: {error}")))?;

    let mut aliases = HashMap::<(String, String), String>::with_capacity(rows.len());
    for row in rows {
        let column: String = row
            .try_get("display_name")
            .map_err(|error| crate::error::internal(format!("Invalid option alias column: {error}")))?;
        let value: String = row
            .try_get("canonical_value")
            .map_err(|error| crate::error::internal(format!("Invalid option alias value: {error}")))?;
        let alias: String = row
            .try_get("canonical_display_alias")
            .map_err(|error| crate::error::internal(format!("Invalid option alias key: {error}")))?;
        aliases.insert((column, alias), value);
    }

    for (column, proto_value) in data.iter_mut() {
        let Some(Kind::StringValue(input)) = proto_value.kind.as_ref() else {
            continue;
        };
        let key = (column.clone(), canonical_alias(input));
        if let Some(canonical_value) = aliases.get(&key) {
            proto_value.kind = Some(Kind::StringValue(canonical_value.clone()));
        }
    }
    Ok(())
}
