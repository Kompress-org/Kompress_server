use sqlx::{PgConnection, Row};
use tonic::Status;

use super::table_spec::{DeletionPolicy, HistoryPolicy, NavigationPolicy, RowScope, TableSpec};

pub(crate) async fn validate(
    connection: &mut PgConnection,
    spec: &TableSpec,
) -> Result<(), Status> {
    spec.validate()?;
    let relation =
        super::schema_qualifier::qualified_table_name(&spec.storage.schema, &spec.storage.relation);
    let columns = sqlx::query(
        "SELECT attribute.attname, kind.typname, attribute.attnotnull
         FROM pg_attribute attribute
         JOIN pg_type kind ON kind.oid = attribute.atttypid
         WHERE attribute.attrelid = to_regclass($1) AND attribute.attnum > 0 AND NOT attribute.attisdropped",
    )
    .bind(&relation).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
    let require = |name: &str, kind: &str, required: bool| -> Result<(), Status> {
        let column = columns
            .iter()
            .find(|row| row.get::<String, _>("attname") == name)
            .ok_or_else(|| {
                Status::failed_precondition(format!(
                    "Storage column '{relation}.{name}' is missing"
                ))
            })?;
        if column.get::<String, _>("typname") != kind
            || (required && !column.get::<bool, _>("attnotnull"))
        {
            return Err(Status::failed_precondition(format!(
                "Storage column '{relation}.{name}' does not match its declaration"
            )));
        }
        Ok(())
    };
    require("id", "int8", true)?;
    let unique_id: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM pg_index stored_index
         JOIN pg_attribute column_meta ON column_meta.attrelid = stored_index.indrelid AND column_meta.attname = 'id'
         WHERE stored_index.indrelid = to_regclass($1) AND stored_index.indisunique AND stored_index.indisvalid
           AND stored_index.indnkeyatts = 1 AND stored_index.indkey[0] = column_meta.attnum AND stored_index.indpred IS NULL)",
    ).bind(&relation).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
    if !unique_id {
        return Err(Status::failed_precondition(
            "Registered storage requires a unique BIGINT id",
        ));
    }
    for column in &spec.storage.columns {
        require(
            &column.physical_name,
            column.column_type.postgres_type(),
            column.required,
        )?;
    }
    if let RowScope::Profile { column } = &spec.storage.row_scope {
        require(column, "int8", true)?;
    }
    if let Some(column) = &spec.storage.created_at {
        require(column, "timestamptz", false)?;
    }
    if spec.storage.deletion == DeletionPolicy::SoftDelete {
        require("deleted", "bool", true)?;
    }
    if spec.storage.history == HistoryPolicy::ManagedVersions {
        require("version", "int8", true)?;
        require("row_revision", "int8", true)?;
    }
    if spec.storage.navigation == NavigationPolicy::Tracked {
        require("deleted", "bool", true)?;
        let tracked: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid = to_regclass($1)
             AND tgname = 'track_table_navigation_visibility' AND tgenabled <> 'D')",
        )
        .bind(&relation)
        .fetch_one(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
        if !tracked {
            return Err(Status::failed_precondition(
                "Tracked navigation requires its storage trigger",
            ));
        }
    }
    Ok(())
}

pub(crate) async fn validate_navigation(
    connection: &mut PgConnection,
    spec: &TableSpec,
    table_id: i64,
) -> Result<(), Status> {
    if spec.storage.navigation != NavigationPolicy::Tracked {
        return Ok(());
    }
    let relation =
        super::schema_qualifier::qualified_table_name(&spec.storage.schema, &spec.storage.relation);
    let tracked: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid = to_regclass($1)
         AND tgname = 'track_table_navigation_visibility' AND tgenabled <> 'D'
         AND tgfoid = 'public.track_table_navigation_visibility'::regproc AND tgargs = $2)",
    )
    .bind(relation)
    .bind(format!("{table_id}\0").into_bytes())
    .fetch_one(connection)
    .await
    .map_err(crate::error::internal)?;
    if !tracked {
        return Err(Status::failed_precondition(
            "Navigation trigger belongs to a different catalog table",
        ));
    }
    Ok(())
}
