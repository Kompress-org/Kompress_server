use crate::catalog::shared::schema_qualifier::quote_identifier;
use crate::db::DatabaseContext;
use crate::table_definition::managed_table::ManagedTableKind;
use crate::table_definition::operations::post_table_definition::{
    is_reserved_schema, validate_profile_scope,
};
use common::proto::kompress::table_definition::{DeleteProfileRequest, DeleteProfileResponse};
use tonic::Status;

struct ProfileTable {
    id: i64,
    table_name: String,
    table_kind: ManagedTableKind,
    owner_module: Option<String>,
}

pub async fn delete_profile(
    db_pool: &DatabaseContext,
    request: DeleteProfileRequest,
) -> Result<DeleteProfileResponse, Status> {
    let profile_name = validate_profile_scope(&request.profile_name)?;
    if is_reserved_schema(&profile_name)
        || profile_name
            .eq_ignore_ascii_case(crate::catalog::shared::table_resolution::GLOBAL_SCHEMA_NAME)
    {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-6c0577e8375f",
        ));
    }

    let schema_change = crate::catalog::shared::read_plan_cache::begin_schema_change(db_pool).await;
    let mut transaction = db_pool
        .begin()
        .await
        .map_err(|error| crate::error::internal(format!("Failed to start transaction: {error}")))?;
    crate::capabilities::runtime::configuration::lock_configuration(&mut transaction).await?;
    let schema_id = crate::catalog::repo::profiles::id_by_name_for_update(
        &mut *transaction,
        &profile_name,
    )
    .await
    .map_err(|error| crate::error::internal(format!("Profile lookup failed: {error}")))?
    .ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::NotFound,
            "server-template-0193c743366f",
            &[("v0", format!("{}", profile_name))],
        )
    })?;

    let profile_tables = sqlx::query_as!(
        ProfileTable,
        r#"SELECT definition.id, definition.table_name,
                  definition.table_kind AS "table_kind: ManagedTableKind",
                  binding.owner_module AS "owner_module?"
           FROM table_definitions definition
           LEFT JOIN table_storage_bindings binding ON binding.table_definition_id = definition.id
           WHERE definition.schema_id = $1 AND definition.deleted = FALSE
           ORDER BY definition.canonical_table_name
           FOR UPDATE OF definition"#,
        schema_id,
    )
    .fetch_all(&mut *transaction)
    .await
    .map_err(|error| crate::error::internal(format!("Profile table lookup failed: {error}")))?;

    let mut sources = Vec::with_capacity(profile_tables.len());
    for table in &profile_tables {
        sources
            .push(crate::catalog::shared::table_source::load(&mut *transaction, table.id).await?);
    }
    reject_profile_table_data(&mut transaction, &profile_tables, &sources).await?;

    // These stores identify profiles by name rather than by a schema foreign
    // key, so the schema row lock cannot stop a concurrent insert into them.
    sqlx::query(
        "LOCK TABLE table_data_imports, table_data_post_idempotency, search_index_outbox IN ACCESS EXCLUSIVE MODE",
    )
    .execute(&mut *transaction)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to lock profile data stores: {error}")))?;

    if !sources.is_empty() {
        let locked_tables = sources
            .iter()
            .map(|source| source.physical_relation())
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>()
            .join(", ");
        let lock_sql = format!("LOCK TABLE {locked_tables} IN ACCESS EXCLUSIVE MODE");
        sqlx::query(sqlx::AssertSqlSafe(lock_sql))
            .execute(&mut *transaction)
            .await
            .map_err(|error| {
                crate::error::internal(format!("Failed to lock profile tables: {error}"))
            })?;
    }

    reject_profile_table_data(&mut transaction, &profile_tables, &sources).await?;

    let profile_table_ids = sqlx::query_scalar!(
        "SELECT id FROM table_definitions WHERE schema_id = $1 FOR UPDATE",
        schema_id,
    )
    .fetch_all(&mut *transaction)
    .await
    .map_err(|error| crate::error::internal(format!("Table history lookup failed: {error}")))?;
    {
        let has_saved_versions: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM record_versions WHERE schema_id = $2 OR member_tables && $1)",
        )
        .bind(&profile_table_ids)
        .bind(schema_id)
        .fetch_one(&mut *transaction)
        .await
        .map_err(|error| crate::error::internal(format!("Saved-version lookup failed: {error}")))?;
        if has_saved_versions {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-652d815d3433",
            ));
        }
    }
    // Row locks are shared across profiles, so the lookup binds this profile.
    let has_row_locks: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM table_row_locks WHERE schema_id = $1)
         OR EXISTS (SELECT 1 FROM record_unlocks WHERE schema_id = $1)",
    )
    .bind(schema_id)
    .fetch_one(&mut *transaction)
    .await
    .map_err(|error| crate::error::internal(format!("Row-lock lookup failed: {error}")))?;
    if has_row_locks {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-profile-row-locks",
        ));
    }
    let has_audit_events: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM row_audit_events WHERE schema_id = $1)",
    )
    .bind(schema_id)
    .fetch_one(&mut *transaction)
    .await
    .map_err(crate::error::internal)?;
    if has_audit_events {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-profile-audit-events",
        ));
    }
    let has_staged_import = sqlx::query_scalar!(
        r#"SELECT EXISTS (SELECT 1 FROM table_data_imports WHERE profile_name = $1) AS "exists!""#,
        profile_name,
    )
    .fetch_one(&mut *transaction)
    .await
    .map_err(|error| crate::error::internal(format!("Staged-import lookup failed: {error}")))?;
    let has_posted_record_history = sqlx::query_scalar!(
        r#"SELECT EXISTS (
               SELECT 1 FROM table_data_post_idempotency
               WHERE profile_name = $1 AND inserted_id IS NOT NULL
           ) AS "exists!""#,
        profile_name,
    )
    .fetch_one(&mut *transaction)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Posted-record history lookup failed: {error}"))
    })?;
    if has_staged_import || has_posted_record_history {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-5f91cd1f8926",
        ));
    }

    crate::capabilities::registry()
        .delete_profile(&mut transaction, schema_id)
        .await?;
    crate::capabilities::runtime::configuration::delete_selection(&mut transaction, &profile_name)
        .await?;
    sqlx::query!("DELETE FROM table_scripts WHERE schema_id = $1", schema_id)
        .execute(&mut *transaction)
        .await
        .map_err(|error| crate::error::internal(format!("Table script cleanup failed: {error}")))?;
    sqlx::query!("DELETE FROM table_data_post_idempotency WHERE profile_name = $1", profile_name)
        .execute(&mut *transaction)
        .await
        .map_err(|error| crate::error::internal(format!("Post history cleanup failed: {error}")))?;
    sqlx::query!("DELETE FROM search_index_outbox WHERE profile_name = $1", profile_name)
        .execute(&mut *transaction)
        .await
        .map_err(|error| crate::error::internal(format!("Search queue cleanup failed: {error}")))?;
    let removed_profile_grants = sqlx::query_scalar::<_, bool>(
        r#"WITH RECURSIVE removed(role) AS (
               DELETE FROM role_permissions
               WHERE object = 'journal:' || $1
                  OR object = 'exchange-rates:' || $1
                  OR object = 'templates:' || $1
                  OR starts_with(object, 'data:' || $1 || '/')
               RETURNING role
           ), affected_roles(name) AS (
               SELECT role FROM removed
               UNION
               SELECT child.name
               FROM roles child
               JOIN affected_roles parent ON child.parent = parent.name
           ), revoked_sessions AS (
               UPDATE users
               SET token_epoch = token_epoch + 1
               WHERE role IN (SELECT name FROM affected_roles)
               RETURNING id
           )
           SELECT EXISTS (SELECT 1 FROM removed)"#,
    )
    .bind(&profile_name)
    .fetch_one(&mut *transaction)
    .await
    .map_err(|error| crate::error::internal(format!("Profile grant cleanup failed: {error}")))?;
    sqlx::query!(
        r#"DELETE FROM table_definition_links link
           USING table_definitions source
           WHERE link.source_table_id = source.id
               AND source.schema_id = $1"#,
        schema_id,
    )
    .execute(&mut *transaction)
    .await
    .map_err(|error| crate::error::internal(format!("Profile link cleanup failed: {error}")))?;
    sqlx::query!("DELETE FROM table_definitions WHERE schema_id = $1", schema_id)
        .execute(&mut *transaction)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Table definition cleanup failed: {error}"))
        })?;

    let drop_schema_sql = format!(
        "DROP SCHEMA IF EXISTS {} CASCADE",
        quote_identifier(&profile_name)
    );
    sqlx::query(sqlx::AssertSqlSafe(drop_schema_sql))
        .execute(&mut *transaction)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Profile schema deletion failed: {error}"))
        })?;
    sqlx::query!("DELETE FROM schemas WHERE id = $1", schema_id)
        .execute(&mut *transaction)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Profile metadata deletion failed: {error}"))
        })?;

    schema_change
        .commit(transaction)
        .await
        .map_err(|error| crate::error::internal(format!("Transaction commit failed: {error}")))?;
    if removed_profile_grants {
        crate::auth::rbac::reload(db_pool).await.map_err(|error| {
            crate::error::internal(format!("Authorization reload failed: {error}"))
        })?;
    }

    Ok(DeleteProfileResponse {
        success: true,
        message: crate::i18n::text_args(
            "server-final-151fd50609f7",
            &[("v0", format!("{}", profile_name))],
        ),
        tables_deleted: profile_tables
            .iter()
            .filter(|table| table.table_kind == ManagedTableKind::Dynamic)
            .count() as i32,
    })
}

async fn reject_profile_table_data(
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    profile_tables: &[ProfileTable],
    sources: &[crate::catalog::shared::table_source::TableSource],
) -> Result<(), Status> {
    let registry = crate::capabilities::registry();
    let mut tables_with_data = Vec::new();
    for (table, source) in profile_tables.iter().zip(sources) {
        // Setup rows are removed with the profile, so they do not hold it.
        if registry.profile_table_rows(table.owner_module.as_deref(), &table.table_name)
            == crate::catalog::module_tables::exposure::ProfileRows::Setup
        {
            continue;
        }
        let has_rows: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT EXISTS (SELECT 1 FROM {} profile_rows)",
            source.read_sql()
        )))
        .fetch_one(&mut **transaction)
        .await
        .map_err(crate::error::internal)?;
        if has_rows {
            tables_with_data.push(table.table_name.clone());
        }
    }

    if !tables_with_data.is_empty() {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-c37e5a0b4cea",
            &[("v0", format!("{}", tables_with_data.join(", ")))],
        ));
    }

    Ok(())
}
