use sqlx::{PgConnection, Row};
use tonic::Status;

use crate::tables_data::row_locks::{ROW_ARCHIVED_AT_COLUMN, ROW_ARCHIVED_BY_COLUMN, ROW_FREEZE_STATE_COLUMN};

use super::table_spec::{DeletionPolicy, HistoryPolicy, NavigationPolicy, RowScope, TableSpec};

#[derive(Clone)]
pub(crate) struct StorageColumn {
    pub name: String,
    pub kind: String,
    pub required: bool,
}

pub(crate) async fn load_columns(
    connection: &mut PgConnection,
    schema: &str,
    table: &str,
) -> Result<Vec<StorageColumn>, Status> {
    let relation = crate::catalog::shared::schema_qualifier::qualified_table_name(schema, table);
    let columns = sqlx::query(
        "SELECT attribute.attname, kind.typname, attribute.attnotnull
         FROM pg_attribute attribute
         JOIN pg_type kind ON kind.oid = attribute.atttypid
         WHERE attribute.attrelid = to_regclass($1) AND attribute.attnum > 0 AND NOT attribute.attisdropped
         ORDER BY attribute.attnum",
    )
    .bind(&relation).fetch_all(connection).await.map_err(crate::error::internal)?;
    columns
        .into_iter()
        .map(|column| {
            Ok(StorageColumn {
                name: column.try_get("attname").map_err(crate::error::internal)?,
                kind: column.try_get("typname").map_err(crate::error::internal)?,
                required: column
                    .try_get("attnotnull")
                    .map_err(crate::error::internal)?,
            })
        })
        .collect()
}

pub(crate) async fn validate(
    connection: &mut PgConnection,
    spec: &TableSpec,
) -> Result<(), Status> {
    spec.validate()?;
    let relation = crate::catalog::shared::schema_qualifier::qualified_table_name(
        &spec.storage.schema,
        &spec.storage.relation,
    );
    let columns = load_columns(connection, &spec.storage.schema, &spec.storage.relation).await?;
    let require = |name: &str, kind: &str, required: bool| -> Result<(), Status> {
        let column = columns
            .iter()
            .find(|column| column.name == name)
            .ok_or_else(|| {
                crate::i18n::status_args(
                    tonic::Code::FailedPrecondition,
                    "server-template-4b40965d24ae",
                    &[("v0", format!("{}", relation)), ("v1", format!("{}", name))],
                )
            })?;
        if column.kind != kind || (required && !column.required) {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-7b79da4db79d",
                &[("v0", format!("{}", relation)), ("v1", format!("{}", name))],
            ));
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
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-5e9694b7f3df",
        ));
    }
    if spec.storage.catalog_managed() {
        let writable: bool = sqlx::query_scalar(
            "SELECT relkind IN ('r', 'p') FROM pg_class WHERE oid = to_regclass($1)",
        )
        .bind(&relation)
        .fetch_one(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
        if !writable {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-0d432a0791c2",
            ));
        }
        let generated_id: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_attribute column_meta
             LEFT JOIN pg_attrdef stored_default ON stored_default.adrelid = column_meta.attrelid AND stored_default.adnum = column_meta.attnum
             WHERE column_meta.attrelid = to_regclass($1) AND column_meta.attname = 'id'
               AND (column_meta.attidentity <> '' OR stored_default.oid IS NOT NULL))",
        ).bind(&relation).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
        if !generated_id {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-9337324afca5",
            ));
        }
        let mut supplied = spec
            .storage
            .columns
            .iter()
            .map(|column| column.physical_name.clone())
            .collect::<Vec<_>>();
        supplied.extend(
            spec.storage
                .links
                .iter()
                .map(|link| link.version_column.clone()),
        );
        if let RowScope::Profile { column } = &spec.storage.row_scope {
            supplied.push(column.clone());
        }
        let generated: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = to_regclass($1)
             AND attname = ANY($2) AND (attgenerated <> '' OR attidentity <> ''))",
        )
        .bind(&relation)
        .bind(&supplied)
        .fetch_one(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
        if generated {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-d0f8bf01d7e1",
            ));
        }
        supplied.extend(["deleted", "row_revision", "version", "created_at"].map(str::to_string));
        let missing: Option<String> = sqlx::query_scalar(
            "SELECT column_meta.attname FROM pg_attribute column_meta
             LEFT JOIN pg_attrdef stored_default ON stored_default.adrelid = column_meta.attrelid AND stored_default.adnum = column_meta.attnum
             WHERE column_meta.attrelid = to_regclass($1) AND column_meta.attnum > 0 AND NOT column_meta.attisdropped
               AND column_meta.attnotnull AND column_meta.attgenerated = '' AND column_meta.attidentity = ''
               AND stored_default.oid IS NULL AND NOT (column_meta.attname = ANY($2)) LIMIT 1",
        ).bind(&relation).bind(&supplied).fetch_optional(&mut *connection).await.map_err(crate::error::internal)?;
        if let Some(column) = missing {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-2f63ad91e2b4",
                &[("v0", format!("{}", column))],
            ));
        }
    }
    for column in &spec.storage.columns {
        if spec.storage.projections.iter().any(|projection| projection.output_column == column.physical_name) {
            continue;
        }
        require(
            &column.physical_name,
            column.column_type.postgres_type(),
            column.not_null,
        )?;
        if columns
            .iter()
            .any(|stored| stored.name == column.physical_name && stored.required != column.not_null)
        {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-0c85bfd9f3fa",
                &[("v0", format!("{}", column.physical_name))],
            ));
        }
    }
    for link in &spec.storage.links {
        if spec.storage.projections.iter().any(|projection| projection.output_column == link.column) {
            continue;
        }
        require(&link.version_column, "int8", false)?;
        let optional_link = columns
            .iter()
            .any(|column| column.name == link.column && !column.required);
        let required_version = columns
            .iter()
            .any(|column| column.name == link.version_column && column.required);
        if optional_link && required_version {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-c8d203d7f551",
            ));
        }
    }
    if let RowScope::Profile { column } = &spec.storage.row_scope {
        require(column, "int8", true)?;
    }
    if let Some(column) = &spec.storage.created_at {
        require(column, "timestamptz", false)?;
    }
    if spec.storage.deletion.is_soft_delete() {
        require("deleted", "bool", true)?;
    }
    if spec.storage.history == HistoryPolicy::ManagedVersions {
        require("version", "int8", true)?;
    }
    if spec.storage.history == HistoryPolicy::ManagedVersions
        || spec.storage.deletion == DeletionPolicy::ManagedSoftDelete
    {
        require("row_revision", "int8", true)?;
        require(ROW_FREEZE_STATE_COLUMN, "text", true)?;
        for (name, kind) in [(ROW_ARCHIVED_AT_COLUMN, "timestamptz"), (ROW_ARCHIVED_BY_COLUMN, "uuid")] {
            require(name, kind, false)?;
            if columns.iter().any(|column| column.name == name && column.required) {
                return Err(crate::i18n::status_args(
                    tonic::Code::FailedPrecondition,
                    "server-template-0c85bfd9f3fa",
                    &[("v0", name.to_string())],
                ));
            }
        }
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
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-e0c08a807355",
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
    let relation = crate::catalog::shared::schema_qualifier::qualified_table_name(
        &spec.storage.schema,
        &spec.storage.relation,
    );
    let tracked: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid = to_regclass($1)
         AND tgname = 'track_table_navigation_visibility' AND tgenabled <> 'D'
         AND tgfoid = 'public.track_table_navigation_visibility'::regproc AND tgargs = $2
         AND (NOT $3 OR tgattr = ''::int2vector OR EXISTS (
             SELECT 1 FROM pg_attribute
             WHERE attrelid = tgrelid AND attname = 'archived_at' AND attnum = ANY(tgattr)
         )))",
    )
    .bind(relation)
    .bind(format!("{table_id}\0").into_bytes())
    .bind(spec.storage.history == HistoryPolicy::ManagedVersions
        || spec.storage.deletion == DeletionPolicy::ManagedSoftDelete)
    .fetch_one(connection)
    .await
    .map_err(crate::error::internal)?;
    if !tracked {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-61a286b236aa",
        ));
    }
    Ok(())
}

pub(crate) async fn provision_lifecycle(
    connection: &mut PgConnection,
    spec: &TableSpec,
) -> Result<(), Status> {
    let versioned = spec.storage.history == HistoryPolicy::ManagedVersions;
    if !versioned && spec.storage.deletion != DeletionPolicy::ManagedSoftDelete {
        return Ok(());
    }
    let relation = crate::catalog::shared::schema_qualifier::qualified_table_name(
        &spec.storage.schema,
        &spec.storage.relation,
    );
    let columns = load_columns(
        &mut *connection,
        &spec.storage.schema,
        &spec.storage.relation,
    )
    .await?;
    if columns.is_empty() {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-0f3d40770d11",
            &[("v0", format!("{}", relation))],
        ));
    }
    let mut definitions = vec![
        ("deleted", "BOOLEAN NOT NULL DEFAULT FALSE", "FALSE"),
        ("row_revision", "BIGINT NOT NULL DEFAULT 1", "1"),
        (
            ROW_FREEZE_STATE_COLUMN,
            "TEXT NOT NULL DEFAULT 'open' CHECK (freeze_state IN ('open', 'frozen', 'sealed'))",
            "'open'::text",
        ),
    ];
    if versioned {
        definitions.extend([
            ("version", "BIGINT NOT NULL DEFAULT 1", "1"),
            (
                "created_at",
                "TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP",
                "CURRENT_TIMESTAMP",
            ),
        ]);
    }
    for (name, definition, _) in &definitions {
        if !columns.iter().any(|column| column.name == *name) {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "ALTER TABLE {relation} ADD COLUMN {name} {definition}"
            )))
            .execute(&mut *connection)
            .await
            .map_err(crate::error::internal)?;
        }
    }
    for (name, kind) in [(ROW_ARCHIVED_AT_COLUMN, "TIMESTAMPTZ"), (ROW_ARCHIVED_BY_COLUMN, "UUID")] {
        if !columns.iter().any(|column| column.name == name) {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "ALTER TABLE {relation} ADD COLUMN {name} {kind}"
            )))
            .execute(&mut *connection)
            .await
            .map_err(crate::error::internal)?;
        }
    }
    validate(&mut *connection, spec).await?;
    let invalid = if versioned {
        "row_revision < 1 OR version < 1"
    } else {
        "row_revision < 1"
    };
    let invalid: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT EXISTS (SELECT 1 FROM {relation} WHERE {invalid})"
    )))
    .fetch_one(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    if invalid {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-464bd7ed6911",
            &[("v0", format!("{}", relation))],
        ));
    }
    for (name, _, default) in definitions {
        let existing: Option<String> = sqlx::query_scalar(
            "SELECT pg_get_expr(stored_default.adbin, stored_default.adrelid)
             FROM pg_attribute column_meta LEFT JOIN pg_attrdef stored_default
               ON stored_default.adrelid = column_meta.attrelid AND stored_default.adnum = column_meta.attnum
             WHERE column_meta.attrelid = to_regclass($1) AND column_meta.attname = $2 AND NOT column_meta.attisdropped",
        ).bind(&relation).bind(name).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
        if !existing.is_some_and(|existing| existing.eq_ignore_ascii_case(default)) {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "ALTER TABLE {relation} ALTER COLUMN {name} SET DEFAULT {default}"
            )))
            .execute(&mut *connection)
            .await
            .map_err(crate::error::internal)?;
        }
    }
    let trigger: Option<bool> = sqlx::query_scalar(
        "SELECT tgfoid = 'public.bump_row_revision'::regproc AND tgtype = 19 AND tgenabled = 'O'
                AND tgnargs = 0 AND tgqual IS NULL AND tgattr = ''::int2vector
         FROM pg_trigger WHERE tgrelid = to_regclass($1) AND tgname = 'bump_row_revision'",
    )
    .bind(&relation)
    .fetch_optional(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    match trigger {
        Some(true) => {}
        Some(false) => {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-dc15c35c13d4",
                &[("v0", format!("{}", relation))],
            ));
        }
        None => {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "CREATE TRIGGER bump_row_revision BEFORE UPDATE ON {relation} FOR EACH ROW EXECUTE FUNCTION public.bump_row_revision()"
            ))).execute(&mut *connection).await.map_err(crate::error::internal)?;
        }
    }
    // Row locks mirror their state into `freeze_state`; this trigger enforces
    // it for every writer. It fires after `bump_row_revision` (alphabetical).
    let immutability: Option<bool> = sqlx::query_scalar(
        "SELECT tgfoid = 'public.enforce_row_immutability'::regproc AND tgtype = 27 AND tgenabled = 'O'
                AND tgnargs = 0 AND tgqual IS NULL AND tgattr = ''::int2vector
         FROM pg_trigger WHERE tgrelid = to_regclass($1) AND tgname = 'enforce_row_immutability'",
    )
    .bind(&relation)
    .fetch_optional(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    match immutability {
        Some(true) => {}
        Some(false) => {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-row-lock-trigger-conflict",
                &[("relation", relation)],
            ));
        }
        None => {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "CREATE TRIGGER enforce_row_immutability BEFORE UPDATE OR DELETE ON {relation} FOR EACH ROW EXECUTE FUNCTION public.enforce_row_immutability()"
            ))).execute(&mut *connection).await.map_err(crate::error::internal)?;
        }
    }
    Ok(())
}
